---
name: verify
description: After changing a SQL model or query, run the old and new versions inside the warehouse with Libra and report how the result data changed (rows, duplicate keys, changed values per column, schema). Use when someone asks whether a SQL change alters the data, and for "이 SQL 바꾸면 데이터가 어떻게 달라져?", "AI가 고친 쿼리 검증해 줘", "이 PR이 결과를 바꾸는지 확인해 줘", "check this SQL change against the data".
---

# Verify

Libra runs the SQL before and after a change inside the warehouse and returns only
aggregates: row counts, empty and duplicate keys, keys on one side only, how many values
changed per column, numeric totals, and schema changes. No row leaves the warehouse.

Libra is a separate part of DE Arsenal. If `libra` is missing, ask the person to add
it as DE Arsenal's install instructions describe; Databricks and Snowflake need their
own support added, DuckDB none.

## 1. Run it after every SQL edit

Edited a file under git? Compare it with the committed version:

```bash
libra diff models/orders.sql --git HEAD --key order_id --engine databricks --format json
```

Two separate files: `libra diff --before old.sql --after new.sql --key order_id`.
Local DuckDB: add `--database warehouse.duckdb` (opened read-only).

- Pick `--key` from the model's grain: the column(s) that should identify one row. Ask
  the person when the grain is unclear; without a key only per-side profiles compare.
- dbt models: pass the compiled SQL (dbt's compile output under `target/compiled/`);
  Libra refuses template tags.
- Large tables: add `--where "event_date >= '2026-11-01'"` to limit the scan.
- The warehouse sign-in comes from environment variables that the person sets, as
  Libra's documentation lists. Never put it in a file or a command line.

## 2. Read the result

Read the JSON `metrics` and say what changed in numbers, before saying the change is done:

- `dup_keys` rose from 0: the edit fans out rows, usually a JOIN on a non-unique column.
  Treat this as a bug unless the person asked for it.
- `only_before` > 0: the edit drops keys (a new filter or an INNER JOIN). `only_after` > 0:
  it adds keys.
- `changes.columns`: how many rows changed in each column, over keys unique on both sides.
  A column you did not mean to touch with a non-zero count is a regression.
- `schema.added/removed/retyped`: columns downstream readers may depend on.
- `verified: false` means that engine has not been run against a real warehouse yet;
  say so when you report.

When arche is installed, run it on the head and base commits first and pass
`--arche <head-run> --arche-base <base-run>`: each difference then carries a
`likely` file:line. Quote it as a likely cause, not a proven one.

If the numbers show an unintended change, fix the SQL and run `libra diff` again. Do not
report the edit as finished on a hunch.

If the project has a contract file for the model, add `--contract <file>`; quote every
`broken:` rule. For a report the person can open, add `--html report.html`, and put your own
explanation in `--notes notes.txt`, never in place of the numbers.

## 3. Gate it

For CI or a repeatable check, add conditions; exit 1 means one held:

```bash
libra diff models/orders.sql --git origin/main --key order_id --fail-on 'dup_keys>0' --fail-on 'only_before>0' --fail-on 'contract_broken>0' --format markdown
```

Exit 2 is a tool error (unparseable SQL, a missing key column, a warehouse error).

## Done when

- `libra diff` ran on the final version of every SQL file you changed, with a key.
- The person has the row, duplicate-key, key and per-column change numbers in words, and
  any unintended change was fixed or explicitly accepted by them.
