"""DLQ(dead-letter queue) 파일 저장소 — 격리된 unit의 batch + 사유를 evidence로 남긴다.

M2-E: DLQ 파일은 재적재 소스가 아니다 — retry는 실제 소스에서 다시 fetch한다
(docs/01-scope.md M2 Task 2.7~2.8). `.arsenal/dlq/{pipeline}/{unit_id}.parquet`
+ `{unit_id}.json`(사유) 쌍으로 저장한다.
"""

import json
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from arsenal_core.errors import FatalError
from arsenal_core.state import UnitSpec
from pugio.validate.gate import Violation


def dlq_dir(state_dir: str | Path, pipeline: str) -> Path:
    return Path(state_dir) / "dlq" / pipeline


def _private(path: Path, mode: int) -> None:
    """격리된 행에는 개인정보가 있을 수 있다: 파일을 쓴 사용자만 읽는다.

    소유자가 다르거나 권한을 지원하지 않는 마운트에서는 그대로 둔다. 격리를 남기는 일이 먼저다.
    """
    with suppress(OSError):
        path.chmod(mode)


def write_dlq(
    state_dir: str | Path,
    pipeline: str,
    unit: UnitSpec,
    batch: pa.RecordBatch,
    violations: list[Violation],
    *,
    split: bool = False,
) -> Path:
    """격리 batch를 parquet으로, 위반 사유를 같은 이름의 json으로 저장한다."""
    d = dlq_dir(state_dir, pipeline)
    d.mkdir(parents=True, exist_ok=True)
    _private(d, 0o700)  # 파일보다 먼저: 쓰는 동안에도 남이 열 수 없다
    parquet_path = d / f"{unit.unit_id}.parquet"
    pq.write_table(pa.Table.from_batches([batch]), parquet_path)  # pyright: ignore[reportUnknownMemberType]
    _private(parquet_path, 0o600)
    reason: dict[str, object] = {
        "unit_id": unit.unit_id,
        "unit_key": unit.unit_key,
        "violations": [{"rule": v.rule, "field": v.field, "count": v.count} for v in violations],
        "quarantined_at": datetime.now(UTC).isoformat(),
    }
    if split:
        # 행 단위 분리: unit은 done이고 이 파일에는 걸러진 행만 들어 있다.
        reason["mode"] = "split"
        reason["rejected_rows"] = batch.num_rows
    _write_reason(d / f"{unit.unit_id}.json", reason)
    return parquet_path


def _write_reason(path: Path, reason: dict[str, object]) -> None:
    path.write_text(json.dumps(reason, ensure_ascii=False, indent=2), encoding="utf-8")
    _private(path, 0o600)


def expire_dlq(
    state_dir: str | Path, pipeline: str, max_age: timedelta, *, now: datetime | None = None
) -> int:
    """``max_age``보다 오래된 격리 행(parquet)을 지우고 지운 파일 수를 돌려준다.

    사유 json은 ``payload_deleted_at``을 적어 남긴다. 그래서 아무도 보지 않은 격리는
    행이 지워진 뒤에도 경보로 남는다.
    """
    reference = now or datetime.now(UTC)
    deleted = 0
    for parquet_path in sorted(dlq_dir(state_dir, pipeline).glob("*.parquet")):
        json_path = parquet_path.with_suffix(".json")
        reason: dict[str, object] | None
        try:
            reason = read_reason(json_path)
            written = datetime.fromisoformat(str(reason["quarantined_at"]))
        except (FileNotFoundError, KeyError, TypeError, ValueError):
            # 사유를 쓰다 죽은 실행이 남긴 파일: 행이 쓰인 시각으로 센다
            reason = None
            written = datetime.fromtimestamp(parquet_path.stat().st_mtime, UTC)
        if reference - written <= max_age:
            continue
        if reason is not None:
            _write_reason(json_path, {**reason, "payload_deleted_at": reference.isoformat()})
        parquet_path.unlink(missing_ok=True)
        deleted += 1
    return deleted


def split_rejected_rows(state_dir: str | Path, pipeline: str) -> int:
    """`on_violation: split`이 DLQ에 남긴 행 수의 합. unit은 done이라 상태 개수에는 안 보인다.

    `dlq retry --unit`(원본을 고친 뒤 재수집)이나 검토 후 DLQ 파일 삭제로 0이 된다.
    """
    total = 0
    for path in sorted(dlq_dir(state_dir, pipeline).glob("*.json")):
        try:
            reason = read_reason(path)
        except (OSError, ValueError) as exc:
            raise FatalError(f"unreadable DLQ record {path}: {exc}") from exc
        if reason.get("mode") == "split":
            rows = reason.get("rejected_rows")
            total += rows if isinstance(rows, int) else 0
    return total


def read_reason(json_path: Path) -> dict[str, object]:
    return json.loads(json_path.read_text(encoding="utf-8"))


def remove_dlq(state_dir: str | Path, pipeline: str, unit_id: str) -> None:
    """parquet + json 둘 다 삭제 — 없으면 조용히 넘어간다 (재호출 안전)."""
    d = dlq_dir(state_dir, pipeline)
    for suffix in (".parquet", ".json"):
        path = d / f"{unit_id}{suffix}"
        path.unlink(missing_ok=True)
