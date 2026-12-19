---
name: detect
description: Run security detection rules over normalized logs with Vigil, write and test new rules, and report which attack techniques have no rule. Use for AWS CloudTrail logs, "보안 로그에서 이상한 거 찾아 줘", "루트 로그인 탐지 룰 만들어 줘", "우리가 못 잡는 공격이 뭐야", "탐지 룰 테스트해 줘".
---

# Detect

Vigil runs detection rules (one SELECT each, over a table called `events`) and
records new alerts. Every rule carries cases it must catch and cases it must
not, and a rule without them fails `vigil test`. Vigil is experimental and reads
one log source today: AWS CloudTrail management events.

Vigil is a separate part of DE Arsenal. If `vigil` is missing, ask the person to add
it as DE Arsenal's install instructions describe.

## 1. Get events

Start from the recipe; it collects, normalizes and writes `data/events`:

```bash
arsenal init cloudtrail-detect --dest <dir>
```

`<dir>` is a new directory. Inside it, `arsenal run` works on the bundled
synthetic sample in `input/sample.jsonl`. For real logs, ask the person to remove
that sample file first (the collect step reads every `input/*.jsonl`, so it would
mix into the alerts), then unpack CloudTrail's `*.json.gz` into the same folder:

```bash
vigil unpack <cloudtrail-folder> --out input/ct.jsonl
arsenal check && arsenal run
```

Digest files under `CloudTrail-Digest/` are skipped. Logs from another source
must be mapped to the same columns with the same rules for `outcome` and
`mfa_used`; the mapping is in the Vigil OCSF mapping reference in DE Arsenal's
documentation.

## 2. Test, run, look at coverage

```bash
vigil test                                        # every rule against its own cases
vigil run --events data/events --out data/alerts  # appends new alerts only
vigil coverage --events data/events --json-only   # techniques with no rule, NULL ratios
```

A second `vigil run` on the same data records 0 new alerts; that is expected.
Exit 1 from `vigil run` means a rule failed or, with `--fail-on high`, a new
alert at that severity or above. Exit 2 is an input problem: a missing column,
`event_time` that is a string, a bad rule file.

Report alerts in words: which rule, how many events, the actor and time of a
few. Look at them with `arsenal peek './data/alerts/*.parquet' --rows 20`.
Personal fields such as the actor may show as `***`; report those by count and
rule, not by value.

From `coverage`, say which techniques have no rule and which columns are mostly
NULL. A rule that reads a NULL column cannot fire.

## 3. Write a rule

Put it in `rules/<id>.yaml`:

```yaml
id: aws-root-console-login
title: Root account console login
severity: high              # low | medium | high | critical
attack: [T1078.004]
source: cloudtrail
query: |
  SELECT * FROM events
  WHERE action = 'ConsoleLogin' AND actor_type = 'Root' AND outcome = 'success'
tests:
  match:
    - { action: ConsoleLogin, actor_type: Root, outcome: success }
  no_match:
    - { action: ConsoleLogin, actor_type: IAMUser, outcome: success }
```

- One SELECT over `events` only, and the result must include `event_id`.
- Write the `no_match` case from the nearest legitimate activity, so the rule is
  shown not to fire on it.
- Run `vigil test` before `vigil run`. Never delete a failing case to make a rule pass.

## 4. Edges to state

- Batch only; the events read in one run must fit in this machine's memory.
- The coverage baseline is 20 hand-picked techniques, not all of ATT&CK.
- Run one `vigil run` per output directory at a time, or an alert can be written twice.

## Done when

- `vigil test` exits 0.
- `vigil run --events data/events --out data/alerts` exits 0 (or 1 only for a
  `--fail-on` alert the person asked for), and a second run reports 0 new alerts.
- The person has the alert count per rule and the uncovered techniques from `vigil coverage`.
