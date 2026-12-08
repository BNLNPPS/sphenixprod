#!/usr/bin/env python3
"""Recover final spider outputs missing one or both FileCatalog rows.

Scan each output directory once, compare filenames with the files and datasets
tables in batches, and read file contents only when catalog metadata is absent.
"""

import argparse
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

import pyodbc

from argparsing import parse_and_set_loglevel
from sphenixdbutils import cnxn_string_map
from sphenixmisc import setup_rot_handler
from sphenixprodrules import RuleConfig, qa_output_rule
from simpleLogger import slogger, DEBUG, INFO, WARN, ERROR


EVENT_MACRO = Path(__file__).with_name("GetEntriesAndEventNr.C")
EVENT_PATTERNS = (
    re.compile(r"Number of Entries:\s*(-?\d+)"),
    re.compile(r"First event number:\s*(-?\d+)"),
    re.compile(r"Last event number:\s*(-?\d+)"),
)
PROGRESS_FILES = 20_000
PROGRESS_SECONDS = 300
EXAMPLE_LIMIT = 10


@dataclass(frozen=True)
class Output:
    path: Path
    lfn: str
    dsttype: str
    run: int
    segment: int


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, help="Production rule YAML")
    parser.add_argument("--rulename", required=True, help="Rule within the YAML")
    runs = parser.add_mutually_exclusive_group(required=True)
    runs.add_argument("--runs", nargs="+", help="One run, an inclusive pair, or a list of 3+ runs")
    runs.add_argument("--runlist", help="File containing run numbers")
    parser.add_argument("--physics-mode", dest="physicsmode")
    parser.add_argument("--qa-output", action="store_true", help="Use the rule's QA triplet")
    parser.add_argument("-t", "--type", dest="output_type",
                        choices=("dst", "hist"), default="dst")
    parser.add_argument("--directory", action="append", type=Path,
                        help="Scan only this final-file directory; may be repeated")
    parser.add_argument("--batch-size", type=int, default=500,
                        help="Maximum names per catalog lookup (default: 500)")
    parser.add_argument("--min-age-minutes", type=int, default=20,
                        help="Skip newer files during recovery (default: 20)")
    parser.add_argument("--andgo", action="store_true",
                        help="Calculate missing metadata and write to FileCatalog; default is preview")
    logging_options = parser.add_mutually_exclusive_group()
    logging_options.add_argument("-v", "--verbose", action="count", default=0,
                                 help="Increase verbosity: -v INFO, -vv DEBUG, -vvv CHATTY")
    logging_options.add_argument("-d", "--debug", action="store_true",
                                 help="Use DEBUG logging")
    logging_options.add_argument("-c", "--chatty", action="store_true",
                                 help="Use CHATTY logging")
    logging_options.add_argument("--loglevel", default="INFO",
                                 choices=("CHATTY", "DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"),
                                 help="Set the logging level explicitly")
    parser.add_argument("--sublogdir", default="/tmp/sphenixprod/reconcile_filecatalog",
                        help="Base directory for rotating logs")
    args = parse_and_set_loglevel(parser)
    if not 1 <= args.batch_size <= 500:
        parser.error("--batch-size must be between 1 and 500")
    if args.min_age_minutes < 0:
        parser.error("--min-age-minutes must be nonnegative")
    return args


def load_rule(args):
    overrides = {"runs": args.runs, "runlist": args.runlist,
                 "nevents": 0, "check_legacy": False, "prodmode": "production"}
    if args.physicsmode:
        overrides["physicsmode"] = args.physicsmode
    rule = RuleConfig.from_yaml_file(
        yaml_file=args.config, rule_name=args.rulename, param_overrides=overrides
    )
    return qa_output_rule(rule) if args.qa_output else rule


def output_root(rule, output_type):
    template = rule.job_config.filesystem["outdir" if output_type == "dst" else "histdir"]
    if "{leafdir}" not in template:
        raise ValueError(f"Output path has no {{leafdir}} component: {template}")
    return Path(template.split("{leafdir}", 1)[0])


def child_directories(path):
    with os.scandir(path) as entries:
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                yield Path(entry.path)


def directories(root, rule, args):
    if args.directory:
        for directory in args.directory:
            directory = directory.absolute()
            try:
                relative = directory.resolve().relative_to(root.resolve())
            except ValueError as error:
                raise ValueError(f"Not a directory below {root}: {directory}") from error
            selected = root / relative
            if not selected.is_dir():
                raise ValueError(f"Not a directory: {selected}")
            yield selected
        return
    for leaf in child_directories(root):
        if not (leaf.name == rule.dsttype or leaf.name.startswith(rule.dsttype + "_")):
            continue
        for run_group in child_directories(leaf):
            directory = run_group if args.output_type == "dst" else run_group / "hist"
            if directory.is_dir():
                yield directory


def list_outputs(directory, rule, args, selected_runs):
    pattern = re.compile(
        rf"^(.+)_{re.escape(rule.dataset)}_{re.escape(rule.outtriplet)}-(\d+)-(\d+)\.root$"
    )
    found = []
    with os.scandir(directory) as entries:
        for entry in entries:
            match = pattern.fullmatch(entry.name)
            if not match or not entry.is_file(follow_symlinks=False):
                continue
            dsttype, run, segment = match.group(1), int(match.group(2)), int(match.group(3))
            if run not in selected_runs:
                continue
            if args.output_type == "dst":
                if not (dsttype == rule.dsttype or dsttype.startswith(rule.dsttype + "_")):
                    continue
            elif not dsttype.startswith(("HIST", "CALIB")):
                continue
            found.append(Output(Path(entry.path), entry.name, dsttype, run, segment))
    return found


def catalog_rows(cursor, outputs):
    """Query both tables for the full batch, retaining duplicate keys as conflicts."""
    names = [output.lfn for output in outputs]
    markers = ",".join("?" for _ in names)
    files, datasets = {}, {}
    cursor.execute(
        f"SELECT lfn, full_host_name, full_file_path, size, md5 "
        f"FROM files WHERE lfn IN ({markers})", names
    )
    for row in cursor.fetchall():
        files.setdefault(row[0], []).append(row)
    cursor.execute(
        f"SELECT filename, runnumber, segment, size, dataset, dsttype, "
        f"events, firstevent, lastevent, tag "
        f"FROM datasets WHERE filename IN ({markers})", names
    )
    for row in cursor.fetchall():
        datasets.setdefault(row[0], []).append(row)
    return files, datasets


def host_for(path):
    return "lustre" if "lustre" in str(path) else "gpfs"


def file_matches(row, output):
    return row[1] == host_for(output.path) and row[2] == str(output.path)


def dataset_matches(row, output, rule):
    return (int(row[1]) == output.run and int(row[2]) == output.segment
            and row[4] == rule.dataset and row[5] == output.dsttype
            and row[9] == rule.outtriplet)


def snapshot(path):
    stat = path.stat()
    identity = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
    return stat, identity


def md5sum(path):
    digest = hashlib.md5()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def event_metadata(path):
    expression = f"{EVENT_MACRO}({json.dumps(str(path))})"
    result = subprocess.run(
        ["root.exe", "-l", "-b", "-q", expression],
        capture_output=True, text=True, check=True,
    )
    values = []
    for pattern in EVENT_PATTERNS:
        matches = pattern.findall(result.stdout)
        if not matches:
            raise ValueError(f"ROOT did not report {pattern.pattern} for {path}: "
                             f"{result.stdout[-1000:]}")
        values.append(int(matches[-1]))
    return tuple(values)


def prepare(output, file_row, dataset_row, rule, min_age_minutes):
    initial, identity = snapshot(output.path)
    age_minutes = (datetime.now().timestamp() - initial.st_mtime) / 60
    if age_minutes < min_age_minutes:
        raise ValueError(f"file is only {age_minutes:.1f} minutes old")
    if file_row and int(file_row[3]) != initial.st_size:
        raise ValueError(f"files.size={file_row[3]} differs from disk size={initial.st_size}")
    if dataset_row and int(dataset_row[3]) != initial.st_size:
        raise ValueError(f"datasets.size={dataset_row[3]} differs from disk size={initial.st_size}")

    checksum = file_row[4] if file_row else md5sum(output.path)
    events, first, last = (
        (dataset_row[6], dataset_row[7], dataset_row[8])
        if dataset_row else event_metadata(output.path)
    )
    if snapshot(output.path)[1] != identity:
        raise ValueError("file changed while metadata was collected")

    # Stageout's original source mtime may be unavailable after a dd copy.
    file_values = (output.lfn, host_for(output.path), str(output.path),
                   datetime.fromtimestamp(initial.st_mtime), initial.st_size, checksum)
    dataset_values = (output.lfn, output.run, output.segment, initial.st_size,
                      rule.dataset, output.dsttype, events, first, last, rule.outtriplet)
    return file_values, dataset_values, identity


def insert_row(cursor, table, columns, values):
    marker = "(" + ",".join("?" for _ in columns) + ")"
    query = (f"INSERT INTO {table} ({','.join(columns)}) VALUES "
             f"{marker} ON CONFLICT DO NOTHING")
    cursor.execute(query, values)


def write_file(connection, output, missing, file_values, dataset_values, identity, rule):
    cursor = connection.cursor()
    try:
        if snapshot(output.path)[1] != identity:
            raise ValueError(f"File changed before catalog insert: {output.path}")
        if missing[0]:
            insert_row(cursor, "files",
                       ("lfn", "full_host_name", "full_file_path", "time", "size", "md5"),
                       file_values)
        if missing[1]:
            insert_row(cursor, "datasets",
                       ("filename", "runnumber", "segment", "size", "dataset",
                        "dsttype", "events", "firstevent", "lastevent", "tag"),
                       dataset_values)
        # ON CONFLICT can hide a concurrent writer. Check before committing.
        found_files, found_datasets = catalog_rows(cursor, [output])
        if snapshot(output.path)[1] != identity:
            raise ValueError(f"File changed before catalog commit: {output.path}")
        file_rows = found_files.get(output.lfn, [])
        dataset_rows = found_datasets.get(output.lfn, [])
        if len(file_rows) != 1 or len(dataset_rows) != 1:
            raise ValueError(f"Incomplete or duplicate catalog rows for {output.lfn}")
        file_row, dataset_row = file_rows[0], dataset_rows[0]
        if (not file_matches(file_row, output)
                or int(file_row[3]) != file_values[4]
                or file_row[4] != file_values[5]
                or not dataset_matches(dataset_row, output, rule)
                or tuple(int(dataset_row[i]) for i in (3, 6, 7, 8))
                   != tuple(dataset_values[i] for i in (3, 6, 7, 8))):
            raise ValueError(f"Catalog conflict for {output.lfn}")
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def log_problem(counts, category, path, reason):
    counts[category] += 1
    message = f"{category.upper()} {path}: {reason}"
    if counts[category] <= EXAMPLE_LIMIT:
        WARN(message)
    else:
        DEBUG(message)
        if counts[category] == EXAMPLE_LIMIT + 1:
            WARN(f"Further {category} details suppressed at INFO; use --loglevel DEBUG")


def main():
    args = arguments()
    sublogdir = setup_rot_handler(args, important_log=False)
    slogger.setLevel(args.loglevel)
    INFO(f"Logging to {sublogdir}")
    rule = load_rule(args)
    root = output_root(rule, args.output_type)
    if (args.output_type == "dst"
            and rule.job_config.filesystem["outdir"] != rule.job_config.filesystem["finaldir"]):
        raise ValueError("This DST rule has a different finaldir; inspect its layout first")
    selected_runs = set(rule.runlist_int)
    INFO(f"Reconciling {args.output_type} outputs for {args.rulename}, "
         f"{len(selected_runs)} runs, {'registering' if args.andgo else 'previewing'}")
    connection = pyodbc.connect(cnxn_string_map["fcw" if args.andgo else "fcr"],
                                autocommit=not args.andgo)
    counts = {"directories": 0, "final_files": 0, "checked": 0, "complete": 0,
              "missing": 0, "registered": 0, "conflicts": 0, "skipped": 0}
    last_progress_files = 0
    last_progress_time = time.monotonic()
    try:
        for directory in directories(root, rule, args):
            counts["directories"] += 1
            outputs = list_outputs(directory, rule, args, selected_runs)
            counts["final_files"] += len(outputs)
            DEBUG(f"{directory}: {len(outputs)} matching final files")
            for start in range(0, len(outputs), args.batch_size):
                section = outputs[start:start + args.batch_size]
                files, datasets = catalog_rows(connection.cursor(), section)
                if args.andgo:
                    connection.commit()  # End the read transaction before hashing files.
                for output in section:
                    now = time.monotonic()
                    if (counts["checked"] - last_progress_files >= PROGRESS_FILES
                            or now - last_progress_time >= PROGRESS_SECONDS):
                        INFO(f"Progress: checked={counts['checked']} directories={counts['directories']} "
                             f"missing={counts['missing']} registered={counts['registered']} "
                             f"conflicts={counts['conflicts']} skipped={counts['skipped']}")
                        last_progress_files = counts["checked"]
                        last_progress_time = now
                    counts["checked"] += 1
                    file_rows = files.get(output.lfn, [])
                    dataset_rows = datasets.get(output.lfn, [])
                    if len(file_rows) > 1 or len(dataset_rows) > 1:
                        log_problem(counts, "conflicts", output.path, "duplicate catalog key")
                        continue
                    file_row = file_rows[0] if file_rows else None
                    dataset_row = dataset_rows[0] if dataset_rows else None
                    if ((file_row and not file_matches(file_row, output))
                            or (dataset_row and not dataset_matches(dataset_row, output, rule))
                            or (file_row and dataset_row
                                and int(file_row[3]) != int(dataset_row[3]))):
                        log_problem(counts, "conflicts", output.path,
                                    "catalog identity or size differs")
                        continue
                    if file_row and dataset_row:
                        counts["complete"] += 1
                        continue
                    counts["missing"] += 1
                    missing = (file_row is None, dataset_row is None)
                    detail = f"{output.path}: {'files ' if missing[0] else ''}{'datasets' if missing[1] else ''}"
                    if not args.andgo and counts["missing"] <= EXAMPLE_LIMIT:
                        INFO(f"MISSING {detail}")
                    elif not args.andgo and counts["missing"] == EXAMPLE_LIMIT + 1:
                        INFO("Further missing-file details suppressed at INFO; use --loglevel DEBUG")
                        DEBUG(f"MISSING {detail}")
                    else:
                        DEBUG(f"MISSING {detail}")
                    if not args.andgo:
                        continue
                    try:
                        file_values, dataset_values, identity = prepare(
                            output, file_row, dataset_row, rule, args.min_age_minutes
                        )
                    except (OSError, ValueError, subprocess.SubprocessError) as error:
                        log_problem(counts, "skipped", output.path, error)
                        continue
                    write_file(connection, output, missing, file_values,
                               dataset_values, identity, rule)
                    counts["registered"] += 1
                    DEBUG(f"Committed {output.path}")
    finally:
        connection.close()
    INFO("Finished: " + " ".join(f"{name}={value}" for name, value in counts.items()))
    return 1 if counts["conflicts"] or counts["skipped"] else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, pyodbc.Error) as error:
        ERROR(f"Recovery failed: {error}")
        sys.exit(1)
