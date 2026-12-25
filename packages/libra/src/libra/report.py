"""Render a report as JSON, text or Markdown, and evaluate --fail-on conditions.

Every number printed here comes from the report; nothing is estimated or rewritten.
"""

from __future__ import annotations

import json
import math
import operator
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import Any

from arsenal_core.errors import FatalError
from libra.attribution import cause_text
from libra.compare import Report

CONDITION = re.compile(r"^\s*([a-z_]+)\s*(>=|<=|==|!=|>|<)\s*(-?\d+(?:\.\d+)?)\s*$")
OPERATORS: dict[str, Callable[[float, float], bool]] = {
    ">": operator.gt,
    ">=": operator.ge,
    "<": operator.lt,
    "<=": operator.le,
    "==": operator.eq,
    "!=": operator.ne,
}
UNVERIFIED = "not yet verified against a real warehouse"
HOME = "https://github.com/Meerkatia/de-arsenal/tree/main/packages/libra"
# Last line of a Markdown report, which usually ends up as a PR comment read by the whole team.
MARKDOWN_FOOTER = f"<sub>Measured by [libra]({HOME}); only aggregates left the warehouse.</sub>"


@dataclass(frozen=True)
class Condition:
    metric: str
    operator: str
    threshold: float

    def __str__(self) -> str:
        return f"{self.metric}{self.operator}{self.threshold:g}"


def parse_conditions(texts: Sequence[str], option: str = "--fail-on") -> list[Condition]:
    conditions: list[Condition] = []
    for text in texts:
        for part in filter(None, (p.strip() for p in text.split(","))):
            match = CONDITION.match(part)
            if match is None:
                raise FatalError(f"{option} {part!r}: expected e.g. dup_keys>0")
            conditions.append(Condition(match[1], match[2], float(match[3])))
    return conditions


def failed(
    report: Report,
    conditions: list[Condition],
    extra: Mapping[str, float] | None = None,
    option: str = "--fail-on",
) -> list[str]:
    metrics = {**report.metrics(), **(extra or {})}
    unknown = [c.metric for c in conditions if c.metric not in metrics]
    if unknown:
        raise FatalError(
            f"{option} refers to {', '.join(unknown)}; available here: {', '.join(sorted(metrics))}"
        )
    return [str(c) for c in conditions if OPERATORS[c.operator](metrics[c.metric], c.threshold)]


def to_json(report: Report, failures: list[str]) -> str:
    body: dict[str, Any] = asdict(report)
    body["metrics"] = report.metrics()
    body["failed"] = failures
    return json.dumps(body, ensure_ascii=False, indent=2, default=str, allow_nan=False)


def _n(value: Any) -> str:
    if isinstance(value, float) and not value.is_integer():
        return f"{value:,.4g}" if abs(value) < 1000 else f"{value:,.2f}"
    if isinstance(value, int | float):
        return f"{int(value):,}"
    return "-" if value is None else str(value)


def _delta(before: Any, after: Any) -> str:
    numbers = isinstance(before, int | float) and isinstance(after, int | float)
    if numbers and not math.isclose(before, after, rel_tol=1e-12, abs_tol=1e-9):
        change = after - before
        return f" ({'+' if change > 0 else ''}{_n(change)})"
    return ""


def _causes(report: Report, group: str, name: str) -> list[tuple[str, str]]:
    block = report.likely_causes or {}
    found: list[dict[str, Any]] = block.get(group, {}).get(name, [])
    return [("", f"<- {cause_text(c)}") for c in found]


def lines(report: Report) -> list[tuple[str, str]]:
    """(label, value) pairs shared by the text and Markdown renderers."""
    b, a = report.before, report.after
    out = [("rows", f"{_n(b.rows)} -> {_n(a.rows)}{_delta(b.rows, a.rows)}")]
    if report.key:
        key = ", ".join(report.key)
        out.append((f"{key} duplicates", f"{_n(b.duplicate_keys)} -> {_n(a.duplicate_keys)}"))
        out += _causes(report, "rows", "dup_keys")
        out.append((f"{key} empty", f"{_n(b.null_keys)} -> {_n(a.null_keys)}"))
    if report.keys is not None:
        out.append(("keys only before", _n(report.keys["only_before"])))
        out += _causes(report, "rows", "only_before")
        out.append(("keys only after", _n(report.keys["only_after"])))
        out += _causes(report, "rows", "only_after")
    if report.changes is not None:
        compared = report.changes["compared_keys"]
        out.append(
            ("rows with changed values", f"{_n(report.changes['changed_rows'])} / {_n(compared)}")
        )
        out += _causes(report, "rows", "changed_rows")
        skipped = (report.keys or {}).get("in_both", compared) - compared
        if skipped:
            out.append(("keys not compared", f"{_n(skipped)} (duplicated on a side)"))
        for name, count in report.changes["columns"].items():
            if count:
                old, new = b.columns[name].get("sum"), a.columns[name].get("sum")
                totals = ""
                if old is not None:
                    totals = f", total {_n(old)} -> {_n(new)}{_delta(old, new)}"
                out.append((f"  {name}", f"{_n(count)} changed{totals}"))
                out += _causes(report, "columns", name)
        for name in report.changes["not_compared"]:
            out.append((f"  {name}", "type changed, values not compared"))
    else:
        # No key: rows cannot be paired, but each column's total still shows what moved
        # (for a one-row summary such as a funnel, that is the whole answer).
        for name, old_col in b.columns.items():
            new_col = a.columns.get(name)
            old, new = old_col.get("sum"), (new_col or {}).get("sum")
            if old is not None and new is not None and _delta(old, new):
                out.append((f"  {name}", f"total {_n(old)} -> {_n(new)}{_delta(old, new)}"))
                out += _causes(report, "columns", name)
    out += _contract_lines(report)
    for column in report.schema["added"]:
        out.append(("column added", f"{column['name']} ({column['type']})"))
        out += _causes(report, "columns", column["name"])
    for column in report.schema["removed"]:
        out.append(("column removed", f"{column['name']} ({column['type']})"))
        out += _causes(report, "columns", column["name"])
    for column in report.schema["retyped"]:
        out.append(("column retyped", f"{column['name']} {column['before']} -> {column['after']}"))
        out += _causes(report, "columns", column["name"])
    return out


def _contract_lines(report: Report) -> list[tuple[str, str]]:
    block = report.contract
    if block is None:
        return []
    old, new = block["before"], block["after"]
    out = [
        (
            f"contract {block['name']}",
            f"{old['passed']}/{old['total']} ({old['grade']}) -> "
            f"{new['passed']}/{new['total']} ({new['grade']})",
        )
    ]
    for rule in block["broken"]:
        detail = f"{_n(rule['before'])} -> {_n(rule['after'])} violating"
        out.append((f"  broken: {rule['column']} {rule['rule']}", detail))
    for rule in block["fixed"]:
        detail = f"{_n(rule['before'])} -> {_n(rule['after'])} violating"
        out.append((f"  fixed: {rule['column']} {rule['rule']}", detail))
    return out


def _header(report: Report) -> list[str]:
    head = [
        f"before: {report.before_label}",
        f"after:  {report.after_label}",
        f"engine: {report.engine}",
    ]
    if not report.verified:
        head[-1] += f" ({UNVERIFIED})"
    return head


def to_text(report: Report, failures: list[str]) -> str:
    rows = lines(report)
    width = max(len(label) for label, _ in rows)
    body = [f"{label.ljust(width)}  {value}" for label, value in rows]
    tail = [f"FAILED: {f}" for f in failures]
    if report.likely_causes is not None:
        body += ["", f"Links marked likely are {report.likely_causes['note']}."]
    return "\n".join([*_header(report), "", *body, *([""] + tail if tail else [])])


def to_markdown(report: Report, failures: list[str]) -> str:
    out = [
        "### libra diff",
        "",
        *[f"- {h}" for h in _header(report)],
        "",
        "| Measure | Change |",
        "|---|---|",
    ]
    out += [f"| {label.strip()} | {value} |" for label, value in lines(report)]
    if report.likely_causes is not None:
        out += ["", f"_Links marked likely are {report.likely_causes['note']}._"]
    if failures:
        out += ["", *[f"**Failed:** `{f}`" for f in failures]]
    out += ["", MARKDOWN_FOOTER]
    return "\n".join(out)
