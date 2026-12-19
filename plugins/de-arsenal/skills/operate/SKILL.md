---
name: operate
description: Run a DE Arsenal project on a schedule and find out when it fails or goes stale, using cron, Windows Task Scheduler, GitHub Actions or a container. Use for "run this every morning", "alert me when it breaks", "is my data up to date", handling secrets, or "매일 자동으로 돌려줘", "실패하면 알려줘", "데이터가 최신인지 확인해줘".
---

# Operate

For publication lineage, run `aquila scan` in the job directory, check skipped
sources, then `aquila lineage published --direction up --format mermaid`.
Explain the published data period and latest attempt separately. JSON lineage
also lists the input files from the successful publication.

The same catalog answers "where is the table with X" and keeps notes on datasets:

```bash
aquila search customer                       # datasets and columns matching a word
aquila show <ref>                            # schema, location, tags, contract
aquila describe <ref> "Daily orders, one row per order"
aquila tag <ref> owner=sales pii=true
```

`<ref>` is a `name` from the JSON `aquila search` prints. Run `aquila scan` again after a
spec changes; the catalog does not follow it on its own.

For a job using `.arsenal/dataset.duckdb`, run `arsenal status` in its folder.
Report last success, the event-time range if configured, and any recorded error.
For a scheduled dataset refresh run `arsenal dataset apply` with the saved rules.
Retain the input folder and DuckDB file between runs. A nonzero status after the
configured input-change interval means the input contents have stopped changing.

The person says when and where ("every morning on this PC, tell me on Slack if
it breaks"); you set it up and show them one test alert.

There is no server or scheduler to install. `arsenal run` is one command that
exits 0 when every step succeeded and non-zero otherwise, so anything that runs a
command on a timer can run it. A rerun continues from where the last one
stopped, so a schedule that fires again after a crash is the retry.

## Before scheduling

1. `arsenal check` passes and `arsenal run` succeeds by hand, twice, the second
   collecting nothing new and leaving every output count unchanged. Schedule `arsenal check && arsenal run` so a bad hand
   edit fails before any data moves.
2. Secrets stay out of every file. The specs only name the environment
   variables that hold them (`dsn_env`, `token_env`), and the person sets the
   values on the machine that runs the job.
3. `.arsenal/` is on a disk that survives between runs. It records what is
   finished. Losing it does not corrupt or duplicate output, but the next run
   fetches everything again, and an API read in `cursor` mode starts from the
   beginning of its feed.

## Setting up the schedule

Any scheduler that runs a command on a timer works: cron on Linux or macOS,
Task Scheduler on Windows, a scheduled CI job, or a container platform. Ask the
person which one they use, and set it up with them. Whatever runs the job needs:

- the project folder as its working directory;
- DE Arsenal on its search path and the secrets in its environment, because a
  scheduler starts with almost nothing set;
- the command `arsenal check && arsenal run`, with its output kept in a log file;
- a failure path: a non-zero exit sends an alert (Slack, mail) that the person
  will see.

Two runs of the same pipeline do not overlap: Arsenal's own lock refuses the
second, which exits 2 with `pipeline ... is busy`. Pick an odd minute rather
than the top of the hour: APIs are busiest on the hour. On Windows, variables
set for the user reach a scheduled task only after the person signs out and in.

For CI or a container, DE Arsenal's repository has deployment examples. The one
thing to carry over is `.arsenal/`: a CI job restores and saves it through its
cache, and a container needs it on a mounted volume. CI caches that go unread
for a while are dropped (after 7 days on GitHub), so a job that runs less often
than that starts from nothing each time. Run either example once by hand and
watch it before relying on it.

## Knowing it is stale, not only that it failed

A job can succeed every night and still deliver nothing new. Schedule a second
check a little after the run:

```bash
pugio status collect.yaml --max-age-seconds 90000    # exits 1 when stale (0.6.6+)
arsenal status --max-age-seconds 90000               # pipelines, streams, transforms, distributed runs; JSON, exits 1 on failed or stale
```

90000 seconds is 25 hours: a daily job with an hour of slack. Wire the
non-zero exit to the same alert as a failed run.

A project whose input is already Parquet has no pipelines, only transforms.
Use `arsenal status --max-age-seconds <limit>` for it (0.8.2 or later; on 0.8.1
and earlier `arsenal status` lists no transforms). Each transform shows its output,
row count, last success and last failure. Run transforms with `arsenal run`, not
`gladius run`: only `arsenal run` records failures. A transform run with
`gladius run` is dated by its output files instead. Without `--max-age-seconds`
nothing is checked for staleness, and a transform that never ran does not alert.

On 0.6.5 and earlier the command prints the alert but exits 0, so check its
output for `status=stale` instead.

## Day-to-day commands

```bash
pugio status collect.yaml --cost     # units done/failed, rows, bytes, last completion
pugio dlq list collect.yaml          # what was set aside and why
```

The end of the job's log file shows the last run's output.

## Housekeeping

Many small runs leave many small Parquet files, which slows queries:

```bash
onager compact --help
onager compact ./data/raw --dry-run      # shows the plan; changes nothing
```

Local directories only. It backs up originals until the rewrite succeeds.

## Tell the person

- What runs, when, and where the log is.
- Where the alert goes, and that they should see one test alert arrive.
- That moving the project to another machine means moving `.arsenal/` with it.

## Done when

- The scheduled command is `arsenal check && arsenal run` and it ran once by hand
  from the scheduler's environment with exit 0.
- A failure path is wired: a forced failure reaches the person (Slack, mail or log).
- `pugio status <spec> --max-age-seconds <limit>` or
  `arsenal status --max-age-seconds <limit>` exits 0 on fresh data and 1 when
  the limit is passed.
