"""CSV rendering of a stored report, for `GET /reports/{report_id}?format=csv`.

The gateway renders CSV on read and never stores it (CONTRACT.md §4).
"""

from __future__ import annotations

import csv
import io
from typing import Any


def _cell(value: Any) -> Any:
    # JSON spells booleans in lower case; Python's str() would give True/False.
    if isinstance(value, bool):
        return "true" if value else "false"
    return value


def render_csv(report: dict[str, Any]) -> str:
    """Render the report's `result` as 1 header row and 1 data row.

    One column per field of `result`, in document order. Fields that are not in
    the result get no column. The ids around the result are not rendered.
    """
    result = report.get("result") or {}
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(result.keys())
    writer.writerow(_cell(value) for value in result.values())
    return buffer.getvalue()
