import pyarrow as pa
import pytest

from arsenal_core.io.records import records_to_batch


def test_a_field_missing_from_the_first_record_is_kept() -> None:
    batch = records_to_batch([{"id": 1}, {"id": 2, "coupon": "X"}, {"coupon": "Y"}])

    assert batch.to_pylist() == [
        {"id": 1, "coupon": None},
        {"id": 2, "coupon": "X"},
        {"id": None, "coupon": "Y"},
    ]


def test_a_later_field_without_any_value_stays_out() -> None:
    # Keeping it would add a column of Arrow type null, which some sinks refuse.
    assert records_to_batch([{"id": 1}, {"id": 2, "coupon": None}]).schema.names == ["id"]


def test_records_with_the_same_fields_match_from_pylist() -> None:
    rows = [{"b": 1, "a": None, "n": {"x": 1}}, {"b": 2, "a": None, "n": {"x": 2}}]
    assert records_to_batch(rows).equals(pa.RecordBatch.from_pylist(rows))
    assert records_to_batch([]).num_rows == 0


def test_mixed_types_still_fail() -> None:
    with pytest.raises(pa.ArrowInvalid):
        records_to_batch([{"id": 1}, {"id": "x"}])
