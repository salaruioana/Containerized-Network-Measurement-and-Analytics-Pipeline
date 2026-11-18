# Raw Measurement Format

Schema for raw measurement JSON objects stored in Garage (`measurements` bucket) for Assignment 2.
See issue **#133** and [`CONTRACT.md`](../CONTRACT.md).

## Storage Location & Immutability

- **Bucket:** `Buckets.MEASUREMENTS` (`"measurements"`)
- **`object_key`:** `<source_host>-<target_host>/<measurement_id>.json` (e.g. `h1-h2/m-001.json`)
- **`object_path`:** `measurements/<object_key>` (e.g. `measurements/h1-h2/m-001.json`)
- **Writer:** Storage Function only (`services/storage_function/`)
- **Readers:** Analytics Function (`services/analytics_function/`)
- **Immutability:** Once written, a raw measurement object is never modified. Redelivery of `measurement.created` must not create a second object or overwrite the stored measurement with different data.

## JSON Schema

All field names use `snake_case`. Optional fields whose value is `null` are omitted when serialized.

| Field | Type | Required | Source / Notes |
|---|---|---|---|
| `measurement_id` | `string` | Yes | `m-…` identifier from `measurement.created` |
| `source_host` | `string` | Yes | `payload.source_host` |
| `target_host` | `string` | Yes | `payload.target_host` |
| `metric` | `string` | Yes | `payload.metric` (e.g. `"latency"`, `"jitter"`, `"throughput"`) |
| `values` | `array[number]` | Yes | Non-empty sample list from `payload.values` (matches `MeasurementPayload.values` and `qos.analyze(..., values=...)`) |
| `timestamp` | `string` | Yes | Authoritative UTC ISO-8601 timestamp from `measurement.created.timestamp` |
| `unit` | `string` | No | `payload.unit` (e.g. `"ms"`, `"mbps"`), omitted if `null` |
| `packets_sent` | `integer` | No | `payload.packets_sent`, omitted if `null` |
| `packets_received` | `integer` | No | `payload.packets_received`, omitted if `null` |

### Why `job_id`, `analysis`, and `threshold_ms` are omitted

Raw measurements are immutable and reusable across multiple analyses (Workflow C: `POST /measurements/{measurement_id}/analyze`). Job- and analysis-specific parameters (`job_id`, `analysis`, `threshold_ms`) belong in the `measurement.analysis.requested` CloudEvent, not inside the raw measurement object.

### Compatibility Notes

- **Assignment 2 (`aic_common/events.py` & `analytics_function/qos.py`):** `values`, `unit`, `packets_sent`, and `packets_received` match `MeasurementPayload` and `qos.analyze()` 1:1.
- **Assignment 1 (`values_ms`):** Assignment 1 stored samples under `values_ms`. Storage writes the canonical Assignment 2 key `values`, while the shared `RawMeasurement` Pydantic model in `aic_common/storage.py` accepts both `values` and `values_ms` on read (`AliasChoices("values", "values_ms")`) and ignores unknown extra fields (`extra="ignore"`).

## Example Objects

### Minimal raw measurement (`measurements/h1-h2/m-001.json`)

```json
{
  "measurement_id": "m-001",
  "source_host": "h1",
  "target_host": "h2",
  "metric": "latency",
  "values": [10, 11, 13, 12, 15],
  "unit": "ms",
  "timestamp": "2026-06-22T10:00:00Z"
}
```

### With optional packet counts (`measurements/h1-h3/m-002.json`)

```json
{
  "measurement_id": "m-002",
  "source_host": "h1",
  "target_host": "h3",
  "metric": "latency",
  "values": [10, 11, 9, 45, 12],
  "unit": "ms",
  "timestamp": "2026-06-22T10:00:00Z",
  "packets_sent": 100,
  "packets_received": 98
}
```

## Reading from Analytics

```python
from aic_common import storage
from aic_common.contract import Buckets

raw_dict = storage.get_json(Buckets.MEASUREMENTS, event_data.object_key, client=s3_client)
raw = storage.RawMeasurement.model_validate(raw_dict)
```

Then pass `raw.metric`, `raw.values`, `raw.unit`, `raw.packets_sent`, and `raw.packets_received` directly into `qos.analyze(...)`.
