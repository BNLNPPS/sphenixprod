from pathlib import Path
from typing import Set,List
from datetime import datetime
from logging.handlers import RotatingFileHandler, TimedRotatingFileHandler
import logging
import subprocess
import bisect # for binary search in sorted lists

from simpleLogger import slogger, CustomFormatter, CHATTY, DEBUG, INFO, WARN, ERROR, CRITICAL  # noqa: F401

# ============================================================================================
def human_event_count(value):
    value = int(value or 0)
    units = (
        (1_000_000_000_000, "T"),
        (1_000_000_000, "B"),
        (1_000_000, "M"),
        (1_000, "k"),
    )
    for scale, suffix in units:
        if abs(value) >= scale:
            return f"{value / scale:.4g}{suffix}"
    return str(value)

# ============================================================================================
def shell_command(command: str, raise_on_error: bool = False) -> List[str]:
    """Minimal wrapper to hide away subbprocess tedium"""
    CHATTY(f"[shell_command] Command: {command}")
    ret=[]
    try:
        ret = subprocess.run(command, shell=True, check=True, capture_output=True).stdout.decode('utf-8').split()
    except subprocess.CalledProcessError as e:
        WARN("[shell_command] Command failed with exit code:", e.returncode)
        if raise_on_error:
            raise

    CHATTY(f"[shell_command] Return value length is {len(ret)}.")
    return ret

# ============================================================================================
def parse_to_mb(s):
    """Parses a memory string (potentially a list) into a list of integers in MB."""
    def _parse_single(val):
        if not val: return 0
        if isinstance(val, (int, float)): return int(val)
        val = str(val).upper().strip()
        if val.endswith('MB'): return int(float(val[:-2]))
        if val.endswith('GB'): return int(float(val[:-2]) * 1024)
        if val.endswith('KB'): return int(float(val[:-2]) / 1024)
        try: return int(float(val))
        except ValueError: return 0

    if isinstance(s, list):
        return [_parse_single(x) for x in s]
    s_str = str(s) if s is not None else ""
    # Split by comma for strings like "2500MB, 4GB"
    return [_parse_single(x) for x in s_str.split(',')]

# ============================================================================================
def parse_to_kb(s):
    if not s: return 0
    if isinstance(s, (int, float)): return int(s)
    s = str(s).upper().strip()
    if s.endswith('KB'): return int(float(s[:-2]))
    if s.endswith('MB'): return int(float(s[:-2]) * 1024)
    if s.endswith('GB'): return int(float(s[:-2]) * 1024 * 1024)
    try: return int(float(s))
    except ValueError: return 0

# ============================================================================================

# ============================================================================================
def setup_rot_handler(args, important_log=True):
    sublogbase = Path(args.sublogdir or '/tmp/sphenixprod/sphenixprod/')
    sublogdir = str(sublogbase / f"{args.rulename}".replace('.yaml', ''))
    Path(sublogdir).mkdir( parents=True, exist_ok=True )
    RotFileHandler = RotatingFileHandler(
        filename=f"{sublogdir}/{str(datetime.today().date())}.log",
        mode='a',
        maxBytes=25*1024*1024, #   maxBytes=5*1024,
        backupCount=10,
        encoding=None,
        delay=0
    )
    RotFileHandler.setFormatter(CustomFormatter())
    slogger.addHandler(RotFileHandler)

    # Keep concise high-severity messages in submitdir for routine inspection.
    # Rotate weekly and keep old files indefinitely; the main rotating log still gets full context.
    if important_log and not getattr(args, "dryrun", False):
        important_log = Path(args.submitdir).resolve() / "important.log"
        important_log.parent.mkdir(parents=True, exist_ok=True)
        ImportantFileHandler = TimedRotatingFileHandler(
            filename=important_log,
            when="W0",
            interval=1,
            backupCount=0,
            encoding=None,
            delay=0,
        )
        ImportantFileHandler.setLevel(logging.ERROR)
        ImportantFileHandler.setFormatter(logging.Formatter(
            "%(asctime)s [%(levelname)s] %(filename)s:%(lineno)d - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        slogger.addHandler(ImportantFileHandler)

    return sublogdir

# ============================================================================================
def should_I_quit(args, myname) -> bool:
    # Exit without fuss if we are already running
    p = subprocess.Popen("ps axuww | /usr/bin/grep $USER",shell=True,stdout=subprocess.PIPE)
    stdout_bytes, stderr_bytes = p.communicate() # communicate() returns bytes
    stdout_str = stdout_bytes.decode(errors='ignore') # Decode to string

    # Construct a search key with script name, config file, and rulename
    # to check for other running instances with the same parameters.
    count_already_running = 0
    for psline in stdout_str.splitlines():
        if myname in psline and args.config in psline and args.rulename in psline and ('--qa-output' in psline) == bool(getattr(args, 'qa_output', False)):
            count_already_running += 1

    CHATTY ( f"Found {count_already_running} instance(s) of {myname} with config {args.config} and rulename {args.rulename} in the process list.")
    if count_already_running == 0:
        ERROR("No running instance found, including myself. That can't be right.")
        exit(1)

    if count_already_running > 1:
        DEBUG(f"Looks like there's already {count_already_running-1} running instance(s) of me. Suggest Stop.")
        return True

    return False

# ============================================================================================
def unlock_file(file_path, dryrun: bool=True):
    lock_name=file_path+".lock"
    DEBUG(f"Deleting lock file {lock_name}")
    if not dryrun:
        Path(lock_name).unlink(missing_ok=True)
        
# ============================================================================================
def lock_file(file_path, dryrun: bool=True, max_lock_age: int=4*60*60) -> bool:
    lock_name=file_path+".lock"
    if Path(lock_name).exists():
        WARN(f"Lock file {lock_name} already exists.")
        # Safety valve. If the lock is old, we assume some job didn't end gracefully and proceed anyway.
        mod_timestamp = Path(lock_name).stat().st_mtime
        mod_datetime = datetime.fromtimestamp(mod_timestamp)
        time_difference = datetime.now() - mod_datetime
        if time_difference.total_seconds() > max_lock_age:
            WARN(f"lock file is already {time_difference.total_seconds()} seconds old. Overriding.")
        else:
            return False

    if not dryrun:
        Path(lock_name).parent.mkdir(parents=True,exist_ok=True)
        Path(lock_name).touch()

    return True

# ============================================================================================
def read_batches(file_path, batch_size=1000):
    with open(file_path, 'r') as file:
        batch = []
        for line in file:
            batch.append(line.strip())
            if len(batch) == batch_size:
                yield batch
                batch = []
        if batch: # Yield any remaining lines in the last batch
            yield batch

# ============================================================================================
def make_chunks(lst, n):
    """Yield successive n-sized chunks from lst."""
    # source https://stackoverflow.com/questions/312443/how-do-i-split-a-list-into-equally-sized-chunks
    for i in range(0, len(lst), n):
        yield lst[i:i + n]

# ============================================================================================
def binary_contains_bisect(arr, x):
    pos = bisect.bisect_left(arr, x)
    if pos != len(arr) and arr[pos] == x:
        return True # pos
    return False # -1

# ============================================================================================
def remove_empty_directories(dirs_to_del: Set[str]):
    """
    Recursively removes all empty subdirectories within the given set of directories.
    If directory_path itself becomes empty after its subdirectories are processed,
    it will also be removed.

    Args:
        dirs_to_del (Set): The directories to process. Used to pop() and insert()
    """
    while dirs_to_del:
        dir = Path(dirs_to_del.pop())
        CHATTY(f"Called for {dir}")
        if not dir.is_dir():
            continue
        # In principle, don't need the not any iter call here, the directory dhoiuld be empty by definition
        if not any(dir.iterdir()):
            try:
                dir.rmdir()
            except OSError as e:
                # This might occur due to permission issues, or if the directory is
                # unexpectedly not empty (e.g., hidden files not listed by iterdir
                # on some specific OS/filesystem configurations, or a race condition).
                print(f"Warning: Could not remove directory '{dir}'. Reason: {e}")
                continue
        parent=dir.parent
        # Check the parent, if empty, add to the set
        if not any(parent.iterdir()):
            dirs_to_del.add(str(parent))
