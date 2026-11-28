# Storage Function

*Owner: Sebastian Hietsch. Code: `services/storage_function/main.py`, `services/aic_common/storage.py`. Tests: `services/tests/test_storage_function.py`, `services/tests/test_storage.py`. Manifest: `knative/storage-function.yaml`. Evidence: `evidence/garage-and-redis.md`, `evidence/raw-object-evidence.md`.*

## Role and Knative Deployment

The Storage Function is a private, stateless Knative Service (`networking.knative.dev/visibility: cluster-local`) with `autoscaling.knative.dev/min-scale: "0"`, running `uvicorn storage_function.main:app` as non-root user `aic` on `$PORT` from image `dev.local/storage-function:dev`. A single Knative Trigger (`storage-function`) delivers binary-mode CloudEvents of exact type `measurement.created` from the default `MTChannelBasedBroker` to `POST /`. All configuration (`S3_ENDPOINT`, `S3_REGION`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `REDIS_HOST`, `REDIS_PORT`, `BROKER_URL`, `LOG_LEVEL`) is injected from `pipeline-config` and `pipeline-secrets`.

## Object Layout and S3 Client (`aic_common/storage.py`)

All services access Garage through `aic_common/storage.py`, which builds a `boto3` client configured with `addressing_style="path"` and explicit `region_name` matching `garage.toml` (`s3_region = "garage"`). Raw measurements are stored in the `measurements` bucket (`Buckets.MEASUREMENTS`) under a deterministic key derived from the host pair and measurement ID:

- **`object_key`:** `<source_host>-<target_host>/<measurement_id>.json` (for example, `h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json`)
- **`object_path`:** `measurements/<object_key>` (for example, `measurements/h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json`)

This separation ensures every service uses `object_key` for S3 operations inside the `measurements` bucket while `GET /measurements/{measurement_id}` exposes `object_path`.

## Raw Measurement Format (`docs/raw-measurement-format.md`)

Before persisting to Garage, `build_raw_measurement` normalizes `measurement.created` into the `RawMeasurement` Pydantic model:

- **Required fields:** `measurement_id`, `source_host`, `target_host`, `metric`, `values`, `timestamp`
- **Optional fields (omitted when `null`):** `unit`, `packets_sent`, `packets_received`

Job- and analysis-specific parameters (`job_id`, `analysis`, `threshold_ms`) are deliberately omitted so the raw object is immutable and reusable across multiple Workflow C re-analyses (`POST /measurements/{measurement_id}/analyze`). `RawMeasurement` serializes samples under `values` (matching `MeasurementPayload` and `qos.analyze`), while accepting both `values` and `values_ms` on read.

## Measurement Metadata (`meas:<measurement_id>`)

The Storage Function is the only writer of `meas:{measurement_id}` in Redis. After the raw object is stored in Garage, it writes all seven metadata fields if the hash does not already exist:

`source_host`, `target_host`, `metric`, `timestamp`, `object_key`, `object_path`, `status` (`"stored"`).

Raw sample arrays are never duplicated into Redis, and analytics results are never copied into `job:*` or `meas:*`.

## Workflow Branching and Delivery Semantics

1. **Workflow A (`analyze_after: false`):** Persist the raw measurement and `meas:{measurement_id}` metadata, mark `job:{job_id}` as `completed`, and emit no follow-up event.
2. **Workflow B (`analyze_after: true`):** Persist the raw measurement and `meas:{measurement_id}` metadata, mark `job:{job_id}` as `stored` *before* emitting, and emit `measurement.analysis.requested` (with `source: "/storage-function"`, `object_key`, `analysis`, `threshold_ms`, and `incoming_id=event["id"]`), logging both incoming and outgoing CloudEvent IDs.
3. **Failure handling:**
   - **Malformed events (`MalformedEvent`) and unknown jobs (`JobNotFound`):** Logged with CloudEvent metadata / `job_id` and acknowledged with `204` so the broker does not retry permanently invalid work.
   - **Permanent data/key validation errors (`ValueError`):** Recorded as `failed_measurement_storage` with `job_id` logged, optionally emitted as `measurement.failed`, and acknowledged (`204`).
   - **Transient backend or broker errors (`StorageError`, `RedisStateError`, `EmitError`):** Leave the job unchanged (`queued` or `stored`), log a warning naming `job_id`, and return `503` so the Broker retries with exponential backoff.

## Idempotency Rule

Because `InMemoryChannel` delivers at least once without ordering guarantees, every step in `process_event` is safe under redelivery:

- **Raw object immutability:** `storage.exists(Buckets.MEASUREMENTS, object_key)` is checked before `put_json`; a redelivered event logs that the object already exists and never writes a second object or modifies the existing one (verified in `evidence/raw-object-evidence.md` via unchanged key, size, `ETag`, and `LastModified`).
- **Metadata guard:** `measurement_exists(redis_client, measurement_id)` prevents redundant rewrites of `meas:{measurement_id}`.
- **Job status guard:** Store-only events allow `{queued, completed}`; store-and-analyze events allow `{queued, stored}`. If a job has already progressed downstream (e.g., `analyzed` or `completed` in Workflow B), `InvalidJobTransition` is logged and acknowledged (`204`) without moving the job backwards or emitting a duplicate `measurement.analysis.requested`. Conversely, if the broker failed after `status` reached `stored`, redelivery skips rewriting the object and re-emits `measurement.analysis.requested`.

## Verification Summary

- **Unit tests (`services/tests/test_storage.py` and `services/tests/test_storage_function.py`):** 23 tests passing using `fakeredis` and `moto`, covering S3 helper behavior, Workflows A and B, duplicate redelivery, broker-retry recovery from `stored`, transient `503` recovery from `queued`, permanent `failed_measurement_storage`, unknown job drop, and malformed event acknowledgement.
- **Cluster evidence (command / output / short explanation format):**
  - `evidence/garage-and-redis.md` (`#180`): live Garage bucket listings (`measurements`, `reports`, `0` CSV objects after `?format=csv`), downloaded raw and report JSON objects, and Redis `appendonly=yes`, `job:*`, and `meas:*` hashes.
  - `evidence/raw-object-evidence.md` (`#181`): Workflow A raw measurement download and double-replayed `measurement.created` verification showing a single immutable raw object in Garage.
