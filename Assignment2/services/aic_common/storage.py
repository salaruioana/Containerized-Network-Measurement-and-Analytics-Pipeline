"""Shared S3-compatible object storage helper for Garage.

Provides a path-style ``boto3`` client configured from environment variables,
JSON read/write/existence helpers, and deterministic key/path builders for the
``measurements`` and ``reports`` buckets.
"""

from __future__ import annotations

import json
import os
from typing import Any

import boto3
from botocore.client import Config
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from aic_common.contract import Buckets, MEASUREMENT_PREFIX, REPORT_PREFIX

DEFAULT_S3_ENDPOINT = "http://garage.default.svc.cluster.local:3900"
DEFAULT_S3_REGION = "garage"

VALID_BUCKETS: frozenset[str] = frozenset(
    {
        Buckets.MEASUREMENTS,
        Buckets.REPORTS,
    }
)

_NOT_FOUND_CODES: frozenset[str] = frozenset(
    {
        "NoSuchKey",
        "NotFound",
        "NoSuchBucket",
        "404",
    }
)


class StorageError(Exception):
    """Base exception for object storage operations."""


class StorageObjectNotFound(StorageError, KeyError):
    """Raised when an object or bucket does not exist in storage."""


class RawMeasurement(BaseModel):
    """Normalized raw measurement stored in the ``measurements`` bucket.

    Serializes samples under ``values`` (matching ``events.MeasurementPayload``
    and ``qos.analyze``), while also accepting Assignment 1's ``values_ms``
    alias on read.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    measurement_id: str
    source_host: str
    target_host: str
    metric: str
    values: list[int | float] = Field(
        min_length=1,
        validation_alias=AliasChoices("values", "values_ms"),
    )
    timestamp: str
    unit: str | None = None
    packets_sent: int | None = None
    packets_received: int | None = None


def _validate_bucket(bucket: str) -> str:
    if bucket not in VALID_BUCKETS:
        raise ValueError(
            f"Invalid bucket {bucket!r}; expected one of {sorted(VALID_BUCKETS)}"
        )
    return bucket


def _validate_key(key: str) -> str:
    if not isinstance(key, str) or not key.strip():
        raise ValueError("Object key must be a non-empty string")
    return key.strip().lstrip("/")


def _validate_host(host: str, field_name: str) -> str:
    if not isinstance(host, str) or not host.strip() or "/" in host:
        raise ValueError(f"Invalid {field_name}: {host!r}")
    return host.strip()


def _is_not_found(exc: ClientError) -> bool:
    code = str(exc.response.get("Error", {}).get("Code", ""))
    status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in _NOT_FOUND_CODES or status == 404


def _serialize_json(data: Any) -> bytes:
    if hasattr(data, "model_dump"):
        dumped = data.model_dump(mode="json", exclude_none=True)
        payload = json.dumps(dumped, ensure_ascii=False, allow_nan=False)
    else:
        payload = json.dumps(
            data,
            ensure_ascii=False,
            allow_nan=False,
            default=str,
        )
    return payload.encode("utf-8")


def get_s3_client(
    endpoint_url: str | None = None,
    region_name: str | None = None,
    aws_access_key_id: str | None = None,
    aws_secret_access_key: str | None = None,
) -> Any:
    """Create a path-style ``boto3`` S3 client configured for Garage.

    Defaults come from ``S3_ENDPOINT``, ``S3_REGION``, ``S3_ACCESS_KEY``, and
    ``S3_SECRET_KEY``.
    """
    endpoint = endpoint_url or os.getenv("S3_ENDPOINT") or DEFAULT_S3_ENDPOINT
    region = region_name or os.getenv("S3_REGION") or DEFAULT_S3_REGION
    access_key = aws_access_key_id or os.getenv("S3_ACCESS_KEY")
    secret_key = aws_secret_access_key or os.getenv("S3_SECRET_KEY")

    config = Config(
        s3={"addressing_style": "path"},
        connect_timeout=5,
        read_timeout=10,
        retries={"max_attempts": 2},
    )

    kwargs: dict[str, Any] = {
        "endpoint_url": endpoint,
        "region_name": region,
        "config": config,
    }
    if access_key:
        kwargs["aws_access_key_id"] = access_key
    if secret_key:
        kwargs["aws_secret_access_key"] = secret_key

    return boto3.client("s3", **kwargs)


def put_json(
    bucket: str,
    key: str,
    data: Any,
    client: Any | None = None,
) -> None:
    """Serialize ``data`` as JSON and store it at ``bucket`` / ``key``."""
    valid_bucket = _validate_bucket(bucket)
    valid_key = _validate_key(key)
    s3 = client if client is not None else get_s3_client()

    try:
        body = _serialize_json(data)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Could not serialize JSON for {valid_bucket}/{valid_key}") from exc

    try:
        s3.put_object(
            Bucket=valid_bucket,
            Key=valid_key,
            Body=body,
            ContentType="application/json",
        )
    except (ClientError, BotoCoreError) as exc:
        raise StorageError(
            f"Could not write {valid_bucket}/{valid_key} to object storage"
        ) from exc


def get_json(
    bucket: str,
    key: str,
    client: Any | None = None,
) -> Any:
    """Read and deserialize a JSON object from ``bucket`` / ``key``."""
    valid_bucket = _validate_bucket(bucket)
    valid_key = _validate_key(key)
    s3 = client if client is not None else get_s3_client()

    try:
        response = s3.get_object(Bucket=valid_bucket, Key=valid_key)
        raw = response["Body"].read().decode("utf-8")
    except ClientError as exc:
        if _is_not_found(exc):
            raise StorageObjectNotFound(
                f"Object '{valid_key}' not found in bucket '{valid_bucket}'"
            ) from exc
        raise StorageError(
            f"Could not read {valid_bucket}/{valid_key} from object storage"
        ) from exc
    except (BotoCoreError, UnicodeDecodeError) as exc:
        raise StorageError(
            f"Could not read {valid_bucket}/{valid_key} from object storage"
        ) from exc

    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise StorageError(
            f"Invalid JSON stored at {valid_bucket}/{valid_key}"
        ) from exc


def exists(
    bucket: str,
    key: str,
    client: Any | None = None,
) -> bool:
    """Return True if ``bucket`` / ``key`` exists in object storage."""
    valid_bucket = _validate_bucket(bucket)
    valid_key = _validate_key(key)
    s3 = client if client is not None else get_s3_client()

    try:
        s3.head_object(Bucket=valid_bucket, Key=valid_key)
        return True
    except ClientError as exc:
        if _is_not_found(exc):
            return False
        raise StorageError(
            f"Could not check existence of {valid_bucket}/{valid_key}"
        ) from exc
    except BotoCoreError as exc:
        raise StorageError(
            f"Could not check existence of {valid_bucket}/{valid_key}"
        ) from exc


def report_id_for(measurement_id: str) -> str:
    """Derive ``report_id`` from ``measurement_id`` (e.g. ``m-a1b2`` -> ``r-a1b2``)."""
    if (
        not isinstance(measurement_id, str)
        or not measurement_id.startswith(MEASUREMENT_PREFIX)
        or measurement_id == MEASUREMENT_PREFIX
        or "/" in measurement_id
    ):
        raise ValueError(f"Invalid measurement_id: {measurement_id!r}")
    suffix = measurement_id[len(MEASUREMENT_PREFIX) :]
    return f"{REPORT_PREFIX}{suffix}"


def measurement_key(
    source_host: str,
    target_host: str,
    measurement_id: str,
) -> str:
    """Return the deterministic ``measurements`` bucket key (e.g. ``h1-h2/m-001.json``)."""
    src = _validate_host(source_host, "source_host")
    dst = _validate_host(target_host, "target_host")
    if (
        not isinstance(measurement_id, str)
        or not measurement_id.startswith(MEASUREMENT_PREFIX)
        or measurement_id == MEASUREMENT_PREFIX
        or "/" in measurement_id
    ):
        raise ValueError(f"Invalid measurement_id: {measurement_id!r}")
    return f"{src}-{dst}/{measurement_id}.json"


def object_path_for(bucket: str, object_key: str) -> str:
    """Build a public ``object_path`` from a bucket and key (e.g. ``measurements/h1-h2/m-001.json``)."""
    valid_bucket = _validate_bucket(bucket)
    valid_key = _validate_key(object_key)
    return f"{valid_bucket}/{valid_key}"


def measurement_object_path(
    source_host: str,
    target_host: str,
    measurement_id: str,
) -> str:
    """Return ``measurements/{object_key}`` for measurement metadata."""
    key = measurement_key(source_host, target_host, measurement_id)
    return object_path_for(Buckets.MEASUREMENTS, key)


def report_key(report_id: str) -> str:
    """Return the deterministic ``reports`` bucket key (e.g. ``r-001.json``)."""
    if not isinstance(report_id, str) or not report_id.strip() or "/" in report_id:
        raise ValueError(f"Invalid report_id: {report_id!r}")

    normalized = report_id.strip()
    if normalized.endswith(".json"):
        normalized = normalized[: -len(".json")]

    if normalized.startswith(MEASUREMENT_PREFIX):
        normalized = report_id_for(normalized)

    if not normalized.startswith(REPORT_PREFIX) or normalized == REPORT_PREFIX:
        raise ValueError(f"Invalid report_id: {report_id!r}")

    return f"{normalized}.json"


def report_object_path(report_id: str) -> str:
    """Return ``reports/{report_key}`` for a report document."""
    return object_path_for(Buckets.REPORTS, report_key(report_id))


def parse_object_path(object_path: str) -> tuple[str, str]:
    """Split ``<bucket>/<object_key>`` into ``(bucket, object_key)``."""
    if not isinstance(object_path, str) or not object_path.strip():
        raise ValueError("Invalid object_path: must be a non-empty string")
    normalized = object_path.strip().lstrip("/")
    bucket, sep, key = normalized.partition("/")
    if not sep or not key:
        raise ValueError(
            f"Invalid object_path {object_path!r}: expected '<bucket>/<key>'"
        )
    _validate_bucket(bucket)
    return bucket, _validate_key(key)


def key_from_object_path(
    object_path: str,
    expected_bucket: str | None = None,
) -> str:
    """Extract the object key from an ``object_path``, optionally checking the bucket."""
    bucket, key = parse_object_path(object_path)
    if expected_bucket is not None:
        _validate_bucket(expected_bucket)
        if bucket != expected_bucket:
            raise ValueError(
                f"Unexpected bucket {bucket!r} in object_path {object_path!r} "
                f"(expected {expected_bucket!r})"
            )
    return key
