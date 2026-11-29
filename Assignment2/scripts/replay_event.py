
"""Replay the same CloudEvent twice through the Knative Broker.

Usage (from the Assignment2 directory):

    python scripts/replay_event.py measurement.created --url http://localhost:8081/default/default

    python scripts/replay_event.py analysis.completed --url http://localhost:8081/default/default --job-id job-d3694828eab9494088d1cb2424806988 --measurement-id m-aedaa5c5a9a844d7807b182086fa4550
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import httpx
from cloudevents.conversion import to_binary

# Make the shared services package importable when running this script
# directly from the Assignment2 directory.
SERVICES_DIR = Path(__file__).resolve().parents[1] / "services"
sys.path.insert(0, str(SERVICES_DIR))

from aic_common import events  # noqa: E402
from aic_common.contract import EventSources, EventTypes  # noqa: E402


def build_payload(
    event_type: str,
    job_id: str,
    measurement_id: str,
) -> events.EventData:
    """Return a valid example payload for the selected event type."""

    if event_type == EventTypes.MEASUREMENT_CREATED:
        return events.MeasurementCreated(
            job_id=job_id,
            measurement_id=measurement_id,
            timestamp="2026-11-29T12:00:00Z",
            payload={
                "source_host": "h1",
                "target_host": "h2",
                "metric": "latency",
                "values": [10, 11, 12, 9, 13],
                "unit": "ms",
                "packets_sent": 5,
                "packets_received": 5,
            },
            analyze_after=False,
        )

    if event_type == EventTypes.ANALYSIS_COMPLETED:
        return events.AnalysisCompleted(
            job_id=job_id,
            measurement_id=measurement_id,
            timestamp="2026-01-01T12:00:00Z",
            result={
                "measurement_id": measurement_id,
                "metric": "latency",
                "unit": "ms",
                "sample_count": 5,
                "average_latency_ms": 17.4,
                "min_latency_ms": 9,
                "max_latency_ms": 45,
                "jitter_ms": 18.0,
                "threshold_ms": 30,
                "anomaly_detected": True,
                "quality": "critical",
            },
        )

    raise ValueError(f"Unsupported event type: {event_type}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Send the same CloudEvent twice to the Knative Broker."
    )
    parser.add_argument(
        "event_type",
        choices=[
            EventTypes.MEASUREMENT_CREATED,
            EventTypes.ANALYSIS_COMPLETED,
        ],
    )
    parser.add_argument(
        "--url",
        default=None,
        help="Broker ingress URL (or set BROKER_INGRESS_URL).",
    )
    parser.add_argument(
        "--job-id",
        default="job-replay-001",
        help="Job ID used in the event payload.",
    )
    parser.add_argument(
        "--measurement-id",
        default="m-replay-001",
        help="Measurement ID used in the event payload.",
    )
    args = parser.parse_args()

    broker_url = args.url or __import__("os").getenv("BROKER_INGRESS_URL")
    if not broker_url:
        parser.error("Provide --url or set BROKER_INGRESS_URL.")

    source = (
        EventSources.MEASUREMENT_API
        if args.event_type == EventTypes.MEASUREMENT_CREATED
        else EventSources.ANALYTICS_FUNCTION
    )

    payload = build_payload(
        args.event_type,
        args.job_id,
        args.measurement_id,
    )
    event = events.build_event(args.event_type, source, payload)

    # Serialize once: both requests must carry the exact same CloudEvent.
    headers, body = to_binary(event)
    event_id = headers["ce-id"]

    print(f"Event type: {args.event_type}")
    print(f"Event ID:   {event_id}")
    print(f"Job ID:     {args.job_id}")
    print(f"Measurement ID: {args.measurement_id}")
    print(f"Broker URL: {broker_url}")
    print("Sending the same event twice...")

    try:
        with httpx.Client(timeout=30.0) as client:
            for attempt in (1, 2):
                response = client.post(
                    broker_url,
                    headers=headers,
                    content=body,
                )
                print(f"Attempt {attempt}: HTTP {response.status_code}")
                response.raise_for_status()
    except httpx.HTTPError as exc:
        print(f"Replay failed: {exc}", file=sys.stderr)
        return 1

    print(f"Replay completed. Both requests used event ID {event_id}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
