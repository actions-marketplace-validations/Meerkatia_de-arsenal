---
name: de-arsenal
description: Build and operate a single-machine DE Arsenal data project from an ordinary request. Use for collecting files or APIs, cleaning data, answering questions about results, or keeping a pipeline up to date. 한국어 요청 예시로 “샘플 CSV 프로젝트를 두 번 실행해 줘”, “이 CSV 정리해 줘”, “거래처별 매출 보여 줘”, “매일 아침 갱신해 줘”가 있다.
---

# DE Arsenal

Use the user's language. Work in their project directory. Resolve bundled references,
scripts and deployment examples relative to this SKILL.md. The user's project
and the installed skill can be in different directories.

If the user asks where to start, offer a sample run, cleanup of their own
files, or a recurring import. Skip this choice when the task is clear.
For a sample, check `arsenal --version` first. If missing, show
`uv tool install de-arsenal` and wait for the user to install it.
Run `arsenal init csv-cleanup --dest <new-directory>` in a fresh location.
Inside it, run `arsenal check`, then `arsenal run` twice. Compare the clean
table after each run with `arsenal query "SELECT id, zip FROM './data/clean/*.parquet' ORDER BY id"`.
Expect three rows both times, including ZIP codes 02139 and 01234. Report
any discrepancy and keep sample files separate from real inputs.

For a recurring local file dataset, use the preview, publish and status workflow in
[start](references/start.md). It reuses the rules agreed on the first publication.

For real inputs, point the collect spec at the user's
files before running so the bundled sample cannot enter their results.

For a new or edited pipeline, follow [start](references/start.md).
For a specific task, read the relevant guide:

- [Collect files, APIs or database tables](references/ingest.md)
- [Clean and aggregate](references/transform.md)
- [Answer a question or export results](references/ask.md)
- [Check data quality](references/trust.md)
- [Schedule and monitor](references/operate.md)
- [Diagnose a failure or unexpected count](references/doctor.md)
- [Stream a growing feed or a Postgres outbox](references/stream.md)
- [Send records to an API or Slack](references/dispatch.md)
- [Grade a project or dataset](references/evaluate.md)
- [Run security detection rules](references/detect.md)
- [Check how a SQL change alters the data](references/verify.md)

Use a shell with DE Arsenal 1.0.0 or later and access to the inputs. Check the
installed version with `arsenal --version` (first line: `de-arsenal <version>`;
a build without that option exits 2, so fall back to
`uv tool list | grep de-arsenal`). If it is missing or older, ask the person to
install or upgrade it from the [install table](https://github.com/Meerkatia/de-arsenal#install). In a hosted chat,
use uploaded files available to that session; without the CLI, profile a
delimited file with `scripts/profile_file.py` beside this file (same arguments
as `pugio profile`). If execution is unavailable,
deliver the project files and the exact local verification command, and identify
which checks still need to run. For recurring jobs use the user's persistent
machine, with the inputs, outputs and checkpoint directory retained between runs.
