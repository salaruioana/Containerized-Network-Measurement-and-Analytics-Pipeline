from __future__ import annotations

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from aic_common.contract import AnalyticsResult, Buckets
from aic_common.storage import (
    DEFAULT_S3_ENDPOINT,
    DEFAULT_S3_REGION,
    RawMeasurement,
    StorageError,
    StorageObjectNotFound,
    exists,
    get_json,
    get_s3_client,
    key_from_object_path,
    measurement_key,
    measurement_object_path,
    object_path_for,
    parse_object_path,
    put_json,
    report_id_for,
    report_key,
    report_object_path,
)


@pytest.fixture(autouse=True)
def clean_aws_env(monkeypatch):
    """Keep host AWS credentials and proxies out of unit tests."""
    monkeypatch.delenv("HTTP_PROXY", raising=False)
    monkeypatch.delenv("HTTPS_PROXY", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")


def test_get_s3_client_uses_env_and_path_style(monkeypatch):
    monkeypatch.setenv("S3_ENDPOINT", "http://test-garage:3900")
    monkeypatch.setenv("S3_REGION", "eu-garage")
    monkeypatch.setenv("S3_ACCESS_KEY", "GKtestaccess")
    monkeypatch.setenv("S3_SECRET_KEY", "testsecret12345678")

    client = get_s3_client()

    assert client.meta.endpoint_url == "http://test-garage:3900"
    assert client.meta.region_name == "eu-garage"
    assert client.meta.config.s3.get("addressing_style") == "path"


def test_get_s3_client_defaults_when_env_missing(monkeypatch):
    monkeypatch.delenv("S3_ENDPOINT", raising=False)
    monkeypatch.delenv("S3_REGION", raising=False)

    client = get_s3_client()

    assert client.meta.endpoint_url == DEFAULT_S3_ENDPOINT
    assert client.meta.region_name == DEFAULT_S3_REGION
    assert client.meta.config.s3.get("addressing_style") == "path"


def test_put_get_and_exists_json():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=Buckets.MEASUREMENTS)

        key = measurement_key("h1", "h2", "m-001")
        payload = {
            "measurement_id": "m-001",
            "source_host": "h1",
            "target_host": "h2",
            "metric": "latency",
            "values": [10, 11, 13],
        }

        assert exists(Buckets.MEASUREMENTS, key, client=client) is False

        put_json(bucket=Buckets.MEASUREMENTS, key=key, data=payload, client=client)

        assert exists(Buckets.MEASUREMENTS, key, client=client) is True
        assert get_json(Buckets.MEASUREMENTS, key, client=client) == payload


def test_put_json_serializes_pydantic_model_excluding_none():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=Buckets.REPORTS)

        model = AnalyticsResult(
            measurement_id="m-001",
            metric="latency",
            sample_count=5,
            average_latency_ms=17.4,
        )
        key = report_key("r-001")

        put_json(bucket=Buckets.REPORTS, key=key, data=model, client=client)
        stored = get_json(Buckets.REPORTS, key, client=client)

        assert stored["measurement_id"] == "m-001"
        assert stored["average_latency_ms"] == 17.4
        assert "throughput_avg_mbps" not in stored


def test_put_json_rejects_nan():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=Buckets.MEASUREMENTS)

        with pytest.raises(ValueError):
            put_json(
                Buckets.MEASUREMENTS,
                "h1-h2/m-001.json",
                {"value": float("nan")},
                client=client,
            )


def test_get_json_raises_not_found_for_missing_object():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=Buckets.REPORTS)

        with pytest.raises(StorageObjectNotFound):
            get_json(Buckets.REPORTS, "r-missing.json", client=client)


def test_storage_operations_wrap_transient_errors_in_storage_error():
    class FailingS3:
        def put_object(self, **kwargs):
            raise ClientError(
                {"Error": {"Code": "InternalError", "Message": "boom"}},
                "PutObject",
            )

        def get_object(self, **kwargs):
            raise ClientError(
                {"Error": {"Code": "ServiceUnavailable", "Message": "busy"}},
                "GetObject",
            )

        def head_object(self, **kwargs):
            raise ClientError(
                {"Error": {"Code": "AccessDenied", "Message": "denied"}},
                "HeadObject",
            )

    failing = FailingS3()

    with pytest.raises(StorageError):
        put_json(Buckets.MEASUREMENTS, "h1-h2/m-001.json", {"a": 1}, client=failing)

    with pytest.raises(StorageError):
        get_json(Buckets.MEASUREMENTS, "h1-h2/m-001.json", client=failing)

    with pytest.raises(StorageError):
        exists(Buckets.MEASUREMENTS, "h1-h2/m-001.json", client=failing)


def test_invalid_bucket_is_rejected():
    with pytest.raises(ValueError, match="Invalid bucket"):
        put_json("other-bucket", "key.json", {"a": 1}, client=object())

    with pytest.raises(ValueError, match="Invalid bucket"):
        get_json("other-bucket", "key.json", client=object())

    with pytest.raises(ValueError, match="Invalid bucket"):
        exists("other-bucket", "key.json", client=object())


def test_key_and_object_path_helpers():
    key = measurement_key("h1", "h2", "m-001")
    assert key == "h1-h2/m-001.json"
    assert object_path_for(Buckets.MEASUREMENTS, key) == "measurements/h1-h2/m-001.json"
    assert (
        measurement_object_path("h1", "h2", "m-001")
        == "measurements/h1-h2/m-001.json"
    )

    assert report_id_for("m-a1b2") == "r-a1b2"
    assert report_key("r-a1b2") == "r-a1b2.json"
    assert report_key("r-a1b2.json") == "r-a1b2.json"
    assert report_key("m-a1b2") == "r-a1b2.json"
    assert report_object_path("r-a1b2") == "reports/r-a1b2.json"


def test_key_helpers_reject_invalid_inputs():
    for bad_id in ("", "m-", "x-001", "m-a/b"):
        with pytest.raises(ValueError):
            report_id_for(bad_id)
        with pytest.raises(ValueError):
            measurement_key("h1", "h2", bad_id)

    for bad_host in ("", "   ", "h1/h2"):
        with pytest.raises(ValueError):
            measurement_key(bad_host, "h2", "m-001")
        with pytest.raises(ValueError):
            measurement_key("h1", bad_host, "m-001")

    for bad_report in ("", "r-", "x-001", "r-a/b"):
        with pytest.raises(ValueError):
            report_key(bad_report)


def test_parse_and_key_from_object_path():
    bucket, key = parse_object_path("measurements/h1-h2/m-001.json")
    assert bucket == Buckets.MEASUREMENTS
    assert key == "h1-h2/m-001.json"

    assert (
        key_from_object_path(
            "measurements/h1-h2/m-001.json",
            expected_bucket=Buckets.MEASUREMENTS,
        )
        == "h1-h2/m-001.json"
    )
    assert (
        key_from_object_path("/reports/r-001.json", expected_bucket=Buckets.REPORTS)
        == "r-001.json"
    )

    for bad_path in ("", "   ", "measurements", "measurements/", "other/a.json"):
        with pytest.raises(ValueError):
            parse_object_path(bad_path)

    with pytest.raises(ValueError, match="Unexpected bucket"):
        key_from_object_path(
            "reports/r-001.json",
            expected_bucket=Buckets.MEASUREMENTS,
        )


def test_raw_measurement_canonical_serialization_and_values_ms_alias():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=Buckets.MEASUREMENTS)

        raw = RawMeasurement(
            measurement_id="m-001",
            source_host="h1",
            target_host="h2",
            metric="latency",
            values=[10, 11, 13, 12, 15],
            unit="ms",
            timestamp="2026-06-22T10:00:00Z",
        )
        key = measurement_key(raw.source_host, raw.target_host, raw.measurement_id)
        put_json(Buckets.MEASUREMENTS, key, raw, client=client)

        stored = get_json(Buckets.MEASUREMENTS, key, client=client)
        assert stored == {
            "measurement_id": "m-001",
            "source_host": "h1",
            "target_host": "h2",
            "metric": "latency",
            "values": [10, 11, 13, 12, 15],
            "unit": "ms",
            "timestamp": "2026-06-22T10:00:00Z",
        }
        assert "packets_sent" not in stored
        assert "packets_received" not in stored

        # Legacy Assignment 1 objects using values_ms still validate cleanly.
        legacy = RawMeasurement.model_validate(
            {
                "measurement_id": "m-002",
                "source_host": "h1",
                "target_host": "h3",
                "metric": "latency",
                "values_ms": [10, 11, 9, 45, 12],
                "timestamp": "2026-06-22T10:00:00Z",
                "packets_sent": 100,
                "packets_received": 98,
                "extra_ignored": "ok",
            }
        )
        assert legacy.values == [10, 11, 9, 45, 12]
        assert legacy.packets_sent == 100
        assert legacy.packets_received == 98

