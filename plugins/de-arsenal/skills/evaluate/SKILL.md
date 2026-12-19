---
name: evaluate
description: Grade a DE Arsenal project or a dataset with Censor and turn the findings into fixes. Use when someone asks whether a pipeline is in good shape, before handing a project to someone else, after a change to see what got better or worse, or for "이 파이프라인 괜찮아?", "점검해 줘", "품질 등급 매겨 줘", "지난번이랑 뭐가 달라졌어?".
---

# Evaluate

Censor reads a project and grades it, with evidence for each check and a fix for
each failure. It never runs a pipeline and never writes to what it audits; its
only output is under `.arsenal/censor/`. That makes it safe to run at any time,
including on someone else's project.

Censor is a separate part of DE Arsenal. If `arsenal eval` says it is missing,
ask the person to add it on the same machine, as DE Arsenal's install
instructions describe.

## 1. Grade the project

Run in the project directory (the one with `arsenal.yaml`):

```bash
censor audit . --lang ko                  # quick: reads the project files only
censor audit . --tier standard --lang ko  # also reads run state and the data written
```

`arsenal eval . --tier standard` is the same command. Use `quick` before the
first run, `standard` once the pipeline has run at least once.

Read the JSON on stdout, not the summary on stderr. Exit code:

| Code | Meaning | What to do |
|---|---|---|
| 0 | no failed check | report the grade and any warnings |
| 1 | at least one failed check | fix (step 2), then rerun |
| 2 | Censor could not run or read the target | read the error; usually a wrong path or a missing install |

Dimensions on `quick`: correctness, quality guards, security, operability,
and readiness for AI assistants. `standard` adds reliability, freshness and data health.
The JSON has `score`, `grade` and a `checks` list; each check has `id`,
`status` (`pass`, `warn`, `fail`, `na`), `evidence` and a `fix`. A freshly
scaffolded recipe exits 1 (no validation rules yet); that is the starting point,
not a broken install.

## 2. Turn failures into fixes

Work through failed checks first, then warnings. For each one, tell the person
what the check found, in their words, and which file the fix goes in. Typical
fixes and the guide that covers them:

| Finding | Fix | Guide |
|---|---|---|
| no validation, no contract | add rules or a `contract:` block | trust |
| secret written in a spec | have the person keep it outside the spec | operate |
| output older than the limit | find why the schedule stopped | operate, doctor |
| rows set aside (DLQ) | look at them, fix the rule or the source | trust |
| key not unique, column all NULL | fix the transform or the key | transform |

The assistant-readiness checks look for one particular assistant's project
files. If they do not fit how the person works, say that these checks do not
apply rather than adding files they will not use.

Change one thing, rerun the pipeline if the fix touched data, then audit again.
Do not edit a spec only to make a check pass when the data underneath is still
wrong; say so instead.

## 3. Freshness needs a limit

Without a limit, a last success older than a week only warns. Ask the person how
old is too old, and pass it:

```bash
censor audit . --tier standard --max-age-hours 26
```

For a daily job, 26 hours leaves room for a late run.

## 4. A dataset without a project

```bash
censor audit --files 'data/clean/*.parquet' --key id --time-column created_at
censor audit --duckdb .arsenal/dataset.duckdb --table published --key id
```

Censor can also read a Postgres table; `censor audit --help` lists the option
that names its connection, which the person sets up and Censor never prints.

`--key` is the column (or columns, comma-separated) that should identify a row.
Ask for it if it is not obvious; a wrong key reports false duplicates.

Over 2,000 files, 5 GB or 50 million rows, the data-health checks are skipped
and the report says so. Then choose one of `--sample 1%`, `--since <date>`
(with `--time-column`) or `--full`, and tell the person which one was used. A
sample that finds no duplicate only warns; it does not prove there are none.

## 5. Compare before and after

```bash
censor report                      # grade history for this project
censor compare <run_a> <run_b>     # checks whose status changed
```

Run ids are in `censor report`. Use `compare` after a fix to show that the
failure went away and nothing else broke.

## Done when

- `censor audit . --tier standard` exits 0, or every remaining failure has been
  explained to the person with the reason it is left.
- The report under `.arsenal/censor/` exists and the person knows where.
- After a fix, `censor compare` shows the fixed check changed and no other check
  went from pass to fail.
