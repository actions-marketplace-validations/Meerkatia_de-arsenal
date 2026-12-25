from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from _sink_contract import (
    assert_composite_merge_key_upsert,
    assert_in_batch_duplicate_key_keeps_last,
    assert_merge_updates_changed_rows,
    assert_two_different_batches_accumulate,
    assert_write_twice_same_unit_is_idempotent,
    make_unit,
)

from arsenal_core.errors import FatalError, RetryableError
from arsenal_core.spec.models import DuckDBSinkSpec
from pugio.sinks.duckdb import DuckDBSink


def make_sink(
    tmp_path: Path, *, table: str = "t", merge_key: list[str] | None = None
) -> tuple[DuckDBSink, Path]:
    db_path = tmp_path / "sink.duckdb"
    spec = DuckDBSinkSpec(
        type="duckdb", path=str(db_path), table=table, merge_key=merge_key or ["id"]
    )
    return DuckDBSink(spec), db_path


def readback(db_path: Path, table: str = "t") -> list[dict[str, object]]:
    con = duckdb.connect(str(db_path))
    try:
        arrow_table = con.sql(f'SELECT * FROM "{table}"').to_arrow_table()  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        return arrow_table.to_pylist()  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    finally:
        con.close()


def test_write_twice_same_unit_row_count_unchanged(tmp_path: Path) -> None:
    sink, db_path = make_sink(tmp_path)
    assert_write_twice_same_unit_is_idempotent(sink, lambda: readback(db_path))


def test_merge_updates_changed_rows(tmp_path: Path) -> None:
    sink, db_path = make_sink(tmp_path)
    assert_merge_updates_changed_rows(sink, lambda: readback(db_path))


def test_write_two_different_batches_accumulates(tmp_path: Path) -> None:
    sink, db_path = make_sink(tmp_path)
    assert_two_different_batches_accumulate(sink, lambda: readback(db_path))


def test_in_batch_duplicate_key_keeps_last(tmp_path: Path) -> None:
    sink, db_path = make_sink(tmp_path)
    assert_in_batch_duplicate_key_keeps_last(sink, lambda: readback(db_path))


def test_composite_merge_key_upsert(tmp_path: Path) -> None:
    sink, db_path = make_sink(tmp_path, table="t_composite", merge_key=["a", "b"])
    assert_composite_merge_key_upsert(sink, lambda: readback(db_path, table="t_composite"))


def test_write_failure_raises_fatal_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """DELETE/INSERT 트랜잭션 도중 duckdb 이외의(비-IO/트랜잭션) 예외가 나면
    FatalError로 감싸 전파하고 롤백한다 — 재시도해도 같은 버그가 재현될 뿐이라
    RetryableError로 분류하지 않는다 (M2-F FIX 1)."""
    sink, _ = make_sink(tmp_path)
    u = make_unit("boom")
    batch = pa.RecordBatch.from_pylist([{"id": 1, "v": "a"}])
    sink.write(u, batch)  # 테이블 생성

    real_connect = duckdb.connect

    class BoomConnection:
        def __init__(self, real: object) -> None:
            self._real = real

        def register(self, *a: object, **kw: object) -> None:
            return self._real.register(*a, **kw)  # type: ignore[attr-defined]

        def execute(self, sql: str, *a: object, **kw: object) -> object:
            if sql.strip().upper().startswith("INSERT"):
                raise RuntimeError("simulated failure")
            return self._real.execute(sql, *a, **kw)  # type: ignore[attr-defined]

        def close(self) -> None:
            return self._real.close()  # type: ignore[attr-defined]

    def fake_connect(path: str) -> object:
        return BoomConnection(real_connect(path))

    monkeypatch.setattr(duckdb, "connect", fake_connect)
    with pytest.raises(FatalError):
        sink.write(u, batch)


def test_connect_lock_contention_is_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M2 최종 리뷰 FIX 2: connect()가 try 바깥에 있으면 락 경합 중인 .duckdb 파일에
    붙으려 할 때 나는 duckdb.IOException이 분류 없이 그대로 escape한다 (재시도도
    안 되고 사용자에게 raw traceback).

    실제 락 경합은 duckdb가 같은 프로세스 안에서는 같은 파일에 여러 커넥션을
    열어도 락을 걸지 않는다(실측: 진짜 다른 OS 프로세스가 파일을 잡고 있어야
    IOException이 난다) — pytest의 coverage/spawn 환경에서 실제 서브프로세스로
    안정적으로 재현하는 건 깨지기 쉬워, 스펙이 명시적으로 허용하는 대로
    connect() 실패를 결정론적으로 monkeypatch해 같은 코드 경로(예전엔 try 바깥이라
    분류 없이 샜던 경로)를 검증한다."""
    sink, db_path = make_sink(tmp_path)
    u = make_unit("first")
    sink.write(u, pa.RecordBatch.from_pylist([{"id": 1, "v": "a"}]))  # 파일/테이블 존재하게 만든다

    real_connect = duckdb.connect

    def fake_connect(path: str) -> object:
        if path == str(db_path):
            raise duckdb.IOException(
                f'IO Error: Could not set lock on file "{path}": '
                "Conflicting lock is held by another process"
            )
        return real_connect(path)

    monkeypatch.setattr(duckdb, "connect", fake_connect)
    with pytest.raises(RetryableError):
        sink.write(make_unit("second"), pa.RecordBatch.from_pylist([{"id": 2, "v": "b"}]))


def test_binder_error_is_fatal(tmp_path: Path) -> None:
    """스키마가 다른(컬럼 수가 다른) batch를 같은 테이블에 쓰면 duckdb의
    BinderException이 나는데, 이는 영구적 설정/계약 오류라 재시도해도 소용
    없다 — FatalError로 분류해야 한다 (RetryableError가 아니다) (M2-F FIX 1)."""
    sink, _ = make_sink(tmp_path)
    u1 = make_unit("first")
    u2 = make_unit("second")
    sink.write(u1, pa.RecordBatch.from_pylist([{"id": 1, "v": "a"}]))
    with pytest.raises(FatalError):
        sink.write(u2, pa.RecordBatch.from_pylist([{"id": 1, "x": "z", "y": 2}]))


def test_columns_are_matched_by_name_not_position(tmp_path: Path) -> None:
    sink, db_path = make_sink(tmp_path)
    sink.write(make_unit("a"), pa.RecordBatch.from_pylist([{"id": 1, "price": 10, "qty": 2}]))
    # An API that sends the same fields in another order, then leaves one out.
    sink.write(make_unit("b"), pa.RecordBatch.from_pylist([{"id": 2, "qty": 3, "price": 20}]))
    sink.write(make_unit("c"), pa.RecordBatch.from_pylist([{"qty": 4, "id": 3}]))

    assert sorted(readback(db_path), key=lambda r: str(r["id"])) == [
        {"id": 1, "price": 10, "qty": 2},
        {"id": 2, "price": 20, "qty": 3},
        {"id": 3, "price": None, "qty": 4},
    ]


def test_a_column_the_table_lacks_stops_the_write_and_is_named(tmp_path: Path) -> None:
    sink, db_path = make_sink(tmp_path)
    sink.write(make_unit("a"), pa.RecordBatch.from_pylist([{"id": 1}]))
    with pytest.raises(FatalError, match="coupon"):
        sink.write(make_unit("b"), pa.RecordBatch.from_pylist([{"id": 2, "coupon": "X"}]))
    assert readback(db_path) == [{"id": 1}]
