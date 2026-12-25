"""JSON-like records to Arrow without losing fields."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import pyarrow as pa


def records_to_batch(rows: Sequence[Mapping[str, Any]]) -> pa.RecordBatch:
    """One column per field that any record has a value for.

    ``from_pylist`` takes its columns from the first record only, so a field that API or
    message producers leave out when it is empty would be dropped from every other record
    without a warning. A record that lacks a field gets null. A field that the first record
    lacks and that is null everywhere else stays out: it holds nothing and has no type.
    """

    if not rows:
        return pa.RecordBatch.from_pylist([])
    first = rows[0]
    names = dict.fromkeys(first)
    for row in rows:
        for name, value in row.items():
            if value is not None and name not in names:
                names[name] = None
    arrays = [pa.array([row.get(name) for row in rows]) for name in names]
    return pa.RecordBatch.from_arrays(arrays, names=list(names))
