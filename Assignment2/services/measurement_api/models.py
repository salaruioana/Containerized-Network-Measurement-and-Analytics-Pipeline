"""Request bodies of the measurement API. See docs/api-convention.md, §2.

The models check the client's raw JSON before Pydantic converts anything: the
shared event models in aic_common.events are lax and would turn "10" or true into
a number, so every type and range check has to happen here, before a job exists.
"""

from __future__ import annotations

import math
import re
from datetime import datetime, timezone
from typing import Any

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    ValidationInfo,
    field_validator,
)

from aic_common.events import MeasurementPayload

HOST_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")
MAX_NAME_LENGTH = 255
DEFAULT_THRESHOLD_MS = 30


def utc_now() -> str:
    """The current time in the API's timestamp format: UTC, seconds, `Z`."""
    return _format_utc(datetime.now(timezone.utc))


def _format_utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _clean_text(value: Any, field_name: str, max_length: int | None = None) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    if max_length is not None and len(cleaned) > max_length:
        raise ValueError(f"{field_name} is too long")
    return cleaned


def _is_number(value: Any) -> bool:
    # bool is a subclass of int, so True would otherwise pass as 1.
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _non_negative_int(value: Any, field_name: str) -> int | None:
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer")
    return value


def _positive_threshold(value: Any) -> int | None:
    """A positive whole number of milliseconds, or None if it was not sent.

    JSON has no integer type, so 30.0 is accepted and becomes 30. 25.5 would pass
    the event models and fail later in analytics as failed_analysis.
    """
    if value is None:
        return None
    if not _is_number(value):
        raise ValueError("threshold_ms must be a number")
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            raise ValueError("threshold_ms must be a whole number")
        value = int(value)
    if value <= 0:
        raise ValueError("threshold_ms must be positive")
    return value


class MeasurementIn(BaseModel):
    """Workflow A body (`POST /measurements`).

    `analysis` and `threshold_ms` are validated if present but play no part in
    Workflow A; the endpoint leaves them out of the event.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    source_host: str
    target_host: str
    metric: str
    values_ms: list[int | float] = Field(
        validation_alias=AliasChoices("values_ms", "values"),
    )
    unit: str | None = None
    timestamp: str = Field(default_factory=lambda: utc_now())
    packets_sent: int | None = None
    packets_received: int | None = None
    analysis: str | None = None
    threshold_ms: int | None = None

    @field_validator("source_host", "target_host", mode="before")
    @classmethod
    def validate_host(cls, value: Any) -> str:
        cleaned = _clean_text(value, "host", MAX_NAME_LENGTH)
        if not HOST_PATTERN.fullmatch(cleaned):
            raise ValueError("host contains invalid characters")
        return cleaned

    @field_validator("metric", mode="before")
    @classmethod
    def validate_metric(cls, value: Any) -> str:
        cleaned = _clean_text(value, "metric", MAX_NAME_LENGTH)
        if any(ord(character) < 32 or ord(character) == 127 for character in cleaned):
            raise ValueError("metric contains control characters")
        return cleaned

    @field_validator("values_ms", mode="before")
    @classmethod
    def validate_values(cls, value: Any) -> list[int | float]:
        if not isinstance(value, list) or not value:
            raise ValueError("at least one sample is required")
        for sample in value:
            if not _is_number(sample):
                raise ValueError("samples must be numbers")
            if not math.isfinite(sample) or sample < 0:
                raise ValueError("samples must be finite and non-negative")
        return value

    @field_validator("unit", "analysis", mode="before")
    @classmethod
    def validate_optional_text(cls, value: Any) -> str | None:
        if value is None:
            return None
        return _clean_text(value, "value")

    @field_validator("timestamp", mode="before")
    @classmethod
    def validate_timestamp(cls, value: Any) -> str:
        if value is None:
            return utc_now()
        if not isinstance(value, str):
            raise ValueError("timestamp must be an ISO-8601 string")
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("timestamp must be an ISO-8601 string") from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return _format_utc(parsed)

    @field_validator("packets_sent", "packets_received", mode="before")
    @classmethod
    def validate_packet_count(cls, value: Any, info: ValidationInfo) -> int | None:
        return _non_negative_int(value, info.field_name)

    @field_validator("threshold_ms", mode="before")
    @classmethod
    def validate_threshold(cls, value: Any) -> int | None:
        return _positive_threshold(value)

    def to_payload(self) -> MeasurementPayload:
        """The `payload` of `measurement.created`: samples under `values`."""
        return MeasurementPayload(
            source_host=self.source_host,
            target_host=self.target_host,
            metric=self.metric,
            values=self.values_ms,
            unit=self.unit,
            packets_sent=self.packets_sent,
            packets_received=self.packets_received,
        )


class SubmitAnalyzeIn(MeasurementIn):
    """Workflow B body (`POST /measurements/analyze`): `analysis` is required and
    `threshold_ms` is always set, 30 when omitted."""

    analysis: str
    threshold_ms: int = DEFAULT_THRESHOLD_MS

    @field_validator("threshold_ms", mode="before")
    @classmethod
    def validate_threshold(cls, value: Any) -> int:
        threshold = _positive_threshold(value)
        return DEFAULT_THRESHOLD_MS if threshold is None else threshold


class AnalyzeStoredIn(BaseModel):
    """Workflow C body (`POST /measurements/{measurement_id}/analyze`)."""

    model_config = ConfigDict(extra="ignore")

    analysis: str
    threshold_ms: int = DEFAULT_THRESHOLD_MS

    @field_validator("analysis", mode="before")
    @classmethod
    def validate_analysis(cls, value: Any) -> str:
        return _clean_text(value, "analysis")

    @field_validator("threshold_ms", mode="before")
    @classmethod
    def validate_threshold(cls, value: Any) -> int:
        threshold = _positive_threshold(value)
        return DEFAULT_THRESHOLD_MS if threshold is None else threshold


class SubmitResponse(BaseModel):
    """The 202 answer to every POST."""

    job_id: str
    measurement_id: str
    status: str
