# sphenixprod
Production Toolchain for the sPHENIX experiment

Originally based on https://github.com/klendathu2k/slurp with the goal of streamlining and scaling to keep O(100k) farm nodes occupied.

## Installation
All (at least hopefully) dependencies are in `requirements.txt`. 
```sh
pip install -r requirements.txt
source this_sphenixprod.sh
```

## Usage

Run a submission with `create_submission.py`. It requires a config yaml, a rule name, and a run range:

```bash
create_submission.py \
  --config path/to/config.yaml \
  --rulename DST_TRIGGERED_EVENT_run3physics \
  --runs 69600 72000 \
  -vv -n
```

Use `-h` for full help. Key flags:
- `-n` — dry run, nothing is submitted
- `-v` / `-vv` / `-vvv` — increasing verbosity
- `--andgo` — submit immediately after processing

## Recovering final files missing from FileCatalog

A spider interrupted after renaming an output can leave a final .root file
without a FileCatalog entry. Run the reconciliation command from this checkout
after sourcing the toolchain so ODBCINI points to this directory's .odbc.ini:

```bash
source ./this_sphenixprod.sh
python reconcile_filecatalog.py --config path/to/config.yaml --rulename RULE --runs 70000 70010
python reconcile_filecatalog.py --config path/to/config.yaml --rulename RULE --runs 70000 70010 --andgo
```

The first command previews missing rows. The second hashes files only when their
files row is absent, extracts event metadata only when their datasets row is
absent, and commits each recovered file immediately. Catalog lookups still use
batches; both rows for one file are checked before its transaction commits.
Use --runlist instead of
--runs, --qa-output for a QA triplet, --type hist (or -t hist) for histogram
files, or --directory PATH (repeatable) to restrict scanning to known final-file
directories. Files younger than 20 minutes are skipped during --andgo; adjust
with --min-age-minutes. Catalog conflicts and files changed during inspection
are reported and left untouched. Logging reports progress every 20,000 files
or five minutes, plus a final summary. Use -vv or --loglevel DEBUG for
individual file details; --sublogdir selects the rotating log directory. For a
recovered files row, the time field comes from the final file's modification
time, which may differ from the stageout source time if copied with dd.

## Aborting and Cleaning Up a Production

See `Named_Productions.md` in the [prodmacros](https://github.com/sPHENIX-Collaboration/prodmacros) repository.

## Job Exit Codes

All job scripts report a final exit code via `common_runscript_finish.sh`, which records it in the production database. Codes are designed to identify the failure stage at a glance:

| Code | Stage | Meaning |
|------|-------|---------|
| 0 | — | Success |
| 2 | Setup | Bad arguments or configuration error |
| 3 | Setup | Unsupported OS or sPHENIX setup returned a nonzero status |
| 4 | Setup | `OFFLINE_MAIN` does not contain the requested build argument after sPHENIX setup |
| 10 | Input | No input files found (DB query returned empty) |
| 11 | Input | Remote file health check failed (missing or wrong size) |
| 20 | Stage-in | Input file copy failed (dd retries exhausted or source missing) |
| 21 | Stage-in | Input file md5 mismatch after copy |
| 30 | Stage-out | Output file not found (macro produced no output) |
| 31 | Stage-out | Output file copy failed (dd retries exhausted) |
| 90 | Manual | Manual intervention / administratively marked failed |
| 111 | Input | Streaming: wrong number of GL1 or detector list files |
| other | Macro | Propagated directly from `root.exe` exit code |

## Submission Exit Codes

Submission-side scripts (`create_submission.py`, `production_control.py`, `execute_condorsubmission.py`, etc.) use a parallel scheme:

| Code | Stage | Meaning |
|------|-------|---------|
| 0 | — | Success, or graceful soft-stop (nothing to do, queue full, already running) |
| 2 | Config | Bad args, invalid/missing YAML, conflicting fields, outdated YAML, script not found/not executable, host not in steering |
| 3 | Environment | Required module not importable, CVMFS build tag not found, init script missing |
| 10 | Input | No runs to process (empty or missing runlist, runmax < runmin) |
| 40 | Database | Write failure (failed insert/update) |
| 41 | Database | Query failure (non-retryable error or all retries exhausted) |
| 50 | Condor | Infrastructure failure (condor_q failed before submission can proceed) |
| 51 | Condor | Job deliberately removed by production resubmission/control tooling |

## Chunking Support

For large run lists, the submission process can be time-consuming when processing all runs at once. The `--chunk-size` parameter allows you to process runs in smaller chunks, enabling faster feedback and more incremental progress.

### Usage

```bash
# Process all runs at once (default behavior)
create_submission.py --config config.yaml --rulename RULE --runs 1000 2000

# Process runs in chunks of 50
create_submission.py --config config.yaml --rulename RULE --runs 1000 2000 --chunk-size 50

# Process runs from a runlist file in chunks of 100
create_submission.py --config config.yaml --rulename RULE --runlist runs.txt --chunk-size 100
```

### How It Works

- Each chunk goes through the complete pipeline: matching → file creation → DB updates → optional submission
- Runs are processed newest-first within each chunk
- With `--andgo`, jobs are submitted after each chunk completes
- Default: `--chunk-size 0` processes all runs at once (backward compatible)

### Benefits

1. **Faster Time to First Submission**: Start submitting jobs sooner rather than waiting for all runs to be processed
2. **Better Resource Management**: Spread processing over time to avoid overwhelming resources
3. **Incremental Progress**: See results from earlier chunks while later chunks are still processing
4. **Easier Debugging**: Smaller chunks make it easier to identify and fix issues


### Optional QA output tag

A rule may set `params.qadbtag` alongside its primary `params.dbtag`. The primary
triplet and DST filename still decide whether a job needs to run. The QA triplet
uses the same build and version with `qadbtag` in place of `dbtag`; changing only
`qadbtag` does not resubmit a finished primary job.

For a rule producing `DST_CALOFITTING`, the expected QA histogram is
`HIST_DST_CALOFITTING_<dataset>_<build>_<qadbtag>_<version>-<run>-<seg>.root`.
The worker environment supplies `QA_DBTAG`, `PRIMARY_OUTTRIPLET`, and
`QA_OUTTRIPLET`. After sourcing `common_runscript_prep.sh`, scripts also have
`qadbtag`, `qaouttriplet`, `qaoutfile`, `qahistdir`, and `qaoutdir`. A QA macro
should receive `qadbtag` and `qaoutfile`, and stage the result to `qahistdir`.
The same tag-specific `qaoutdir` can hold a future QA DST.

Both spiders scan the QA triplet when `--qa-output` is passed; production control
starts that pass automatically for rules with `qadbtag`. QA outputs are entered
in FileCatalog with the QA triplet. The production job row retains the primary
triplet and filename, plus `qa_tag`, `qa_filename`, `qa_status`, and
`qa_exit_code`. A worker script can record the optional outcome with
`python ${SPHENIXPROD_SCRIPT_PATH}/sphenixdbutils.py qastep --status succeeded`
(or `failed --exit-code N`). `qastep` does not change the primary job status.
A `pending` QA result becomes `missing` when the job ends without a QA report.

Apply `add_qa_job_columns.sql` to an existing production DB before deploying
this framework revision; job completion and resubmission now update the QA columns.
The migration adds the QA status check as NOT VALID to avoid a full scan while
holding the initial table lock. Validate it later using the separate statement
in the migration file. The new columns are also in `create_jobs_table.sql` for
new databases. These schema files are not applied automatically.
