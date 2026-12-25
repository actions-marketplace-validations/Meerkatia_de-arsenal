# Exit codes

Every DE Arsenal command line tool uses the same three exit codes.

| Code | Meaning | Examples |
|---|---|---|
| 0 | The command ran and found nothing wrong | `arsenal run` finished; `arsenal status` has no alert |
| 1 | The command ran and the thing it checked is not OK | stale data in `pugio status --max-age-seconds`, a failed pipeline in `arsenal status`, a failed check in `censor audit`, a `--fail-on` condition in `libra diff`, a model that `libra publish` blocked, a record `pilum run` could not deliver |
| 2 | The command could not do its job | a spec that does not parse, a missing file, a source that cannot be reached, a run that failed, an option used wrongly |

In a scheduler, treat any non-zero code as a failed task. To tell the two apart, alert
a person on 1 (the data needs attention) and retry on 2 (the run did not complete).

## Per tool

| Tool | Exits 1 when |
|---|---|
| `arsenal check` | at least one spec file has errors |
| `arsenal status` | a pipeline, stream, transform or dataset has failed, is stale or falls behind its topic |
| `arsenal dataset status` | the last `apply` did not publish |
| `arsenal eval`, `censor audit` | at least one check failed |
| `pugio status --max-age-seconds` | the last success is older than the limit |
| `aquila show` | the dataset is stale or has contract findings |
| `augur ask` | the generated SQL was rejected or failed to run |
| `ballista plan` | the preflight report is not ready |
| `pilum run` | a record was not delivered |
| `pilum status` | something needs attention (dead letters, a failed last run) |
| `hasta status --fail-on-alert` | the stream is failing, stalled or lagging (without the option it exits 0) |
| `libra diff --fail-on` | a `--fail-on` condition held, for example `dup_keys>0` |
| `libra publish` | a model's result was blocked and its table not changed, or `--verify` found a difference |
| `vigil test`, `vigil run --fail-on` | a rule test failed, or a new alert is at or above the threshold |

Every other failure exits 2, including a run that fails (`arsenal run`, `pugio run`,
`pugio transfer run`, `gladius run`, `hasta run`, `onager compact`).

Before 1.0, the tools other than Censor, Libra and Vigil exited 1 for every failure.
A script that tests for exactly `1` to detect a failed run has to test for non-zero.
