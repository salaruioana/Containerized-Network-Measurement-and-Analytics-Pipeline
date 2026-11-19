"""CSV rendering of a stored report, for `GET /reports/{report_id}?format=csv`.

The API renders CSV on every read and never stores it, so the `reports` bucket
holds JSON only and the CSV always matches the latest analysis.
"""

from __future__ import annotations

import csv
import io
from typing import Any


def _cell(value: Any) -> Any:
    if isinstance(value, bool):
        return "true" if value else "false"
    return value


def render_csv(report: dict[str, Any]) -> str:
    """The report's `result` as 1 header row and 1 data row.

    One column per field of `result`, in document order. A field the analysis
    did not produce has no column. The ids around the result are not rendered;
    `measurement_id` appears because it is a field of `result`.
    """
    result = report.get("result") or {}
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(result.keys())
    writer.writerow(_cell(value) for value in result.values())
    return buffer.getvalue()
