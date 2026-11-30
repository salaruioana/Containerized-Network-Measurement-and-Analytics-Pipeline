# Measurement API Service

*Owner: Yaron. Code: `services/measurement_api/`, tests: `services/tests/test_measurement_api.py`, manifest: `knative/measurement-api.yaml`. Request and id rules: `docs/api-convention.md`.*

> Draft for the report editor (Ioana). The workflow evidence is in `evidence/workflows.md`. Items marked pending there and here still need a run on the complete cluster.

## Role

The measurement API is the only public Knative Service and the only component a client talks to. It validates a request, mints the ids, writes the job as `queued` in Redis and emits one CloudEvent to the broker. For reads it combines what the functions wrote: jobs and measurement metadata from Redis, reports from the `reports` bucket in Garage. It never stores a measurement, computes an analysis or writes a report, and it never waits for the pipeline: every `POST` answers `202` as soon as the broker accepted the event.

## Deployment as a Knative Service

`knative/measurement-api.yaml` follows the team skeleton without the `cluster-local` label, so Kourier routes `Host: measurement-api.default.example.com` to it.

- `autoscaling.knative.dev/min-scale: "0"`: the API scales to zero like the functions, so the cold-start test also covers the public entry point.
- Configuration only through `envFrom` from `pipeline-config` and `pipeline-secrets`: exactly the 8 variables the code reads (Redis, S3, `BROKER_URL`, `LOG_LEVEL`). No `PORT` entry; Knative sets it and the image listens on it.
- `enableServiceLinks: false`: otherwise Kubernetes injects `REDIS_PORT=tcp://<ip>:6379` for the `redis` Service, which would overwrite the numeric port the code expects.
- Readiness and liveness probes on `/health`, which checks only the process. A Redis or broker outage therefore never makes Knative restart healthy pods.
- `dev.local/measurement-api:dev` with `imagePullPolicy: Never`; the image runs as the non-root user `aic` and copies its code with `--chown=aic:aic`, so it also works when the checkout's files are `0600`.

**Stateless.** The process holds no jobs, measurements or reports. `app.state` holds only lazily created Redis and S3 clients; every request reads the current state, so any replica, or a replica started from zero, answers the same.

## What happens on a POST

1. **Validate.** Strict Pydantic models check the raw JSON before any conversion: required fields, at least one finite non-negative sample, `values` as an alias of `values_ms`, packet counts as non-negative integers (an explicit `0` is kept), `threshold_ms` as a positive whole number (default 30), timestamps normalized to UTC with arrival time as the default. Any problem is `400 {"error": "<field>: <reason>"}` and nothing is written. The message names the field but never echoes the input.
2. **Workflow C only:** the path id needs the `m-` prefix (otherwise `404` without a Redis call) and `meas:<id>` must exist (otherwise `404` before any job exists).
3. **Create the job:** mint `job-<uuid4>` (and `m-<uuid4>` for A and B), then `HSET job:<id> measurement_id … status queued`.
4. **Emit** one binary-mode CloudEvent from `/measurement-api` with the shared `emit()`:

| Workflow | Event type | Data |
|---|---|---|
| A | `measurement.created` | `job_id`, `measurement_id`, `timestamp`, `payload` (samples as `values`), `analyze_after: false` |
| B | `measurement.created` | the same plus `analyze_after: true`, `analysis`, effective `threshold_ms` |
| C | `measurement.analysis.requested` | `job_id`, `measurement_id`, the stored `timestamp` and `object_key`, `analysis`, effective `threshold_ms` |

5. **Answer** `202 {"job_id", "measurement_id", "status": "queued"}` and log one line with `job_id`, `measurement_id`, `event_type` and the CloudEvent id, which links the API to the eventing trace.

Writing the job before emitting means no function can receive an event for a job that does not exist. If the broker rejects the event, the API deletes exactly that job and answers `503 {"error": "event broker unavailable"}`, so no job stays `queued` forever. A failure of the rollback itself is logged and the client still sees the broker error.

## Reads

- `GET /jobs/{id}` returns `measurement_id`, `status` and, for failed jobs, `error`. Once the job references a report, the API reads that report from Garage and adds `report_id` and its `result`. The result therefore exists once, inside the report, and is never copied into Redis. A missing report object leaves both fields out; an unreachable Garage is `503`, never a `404`.
- `GET /measurements/{id}` returns exactly the 7 contract fields with `object_path` as the storage function wrote it; `object_key` and any other hash field are never returned.
- `GET /reports/{id}` returns the stored JSON, or with `?format=csv` the `result` as one header and one data row (`Content-Type: text/csv`). The CSV is rendered on every request and never stored, so the `reports` bucket holds no CSV objects. Only `r-` ids reach Garage.

## Error handling

All errors are `{"error": "..."}`, including FastAPI's own `404`/`405`: `400` invalid body or `format`, `404` unknown or malformed id, `503` for the broker (`event broker unavailable`), Redis (`job store unavailable`) or Garage (`object store unavailable`). Tracebacks go to the log only.

## Tests

- **Unit tests** (`cd services && pytest tests/test_measurement_api.py`, no cluster): 30 passed. FastAPI dependency overrides inject fakeredis, a fake S3 that fails on any write and a recording `emit()` that serializes each event exactly like the real one and checks that the job was already `queued` when it was called.
- **Black-box suite** (`make test-api`) on the complete cluster: 30 passed; **Bruno** (`make test-bruno`): 11 of 11 requests, 12 of 12 assertions (report §4.1, 28 Nov 2026).
- Before the functions were deployed, the API alone already passed the 19 black-box tests that do not need the pipeline and 8 of 11 Bruno requests; the other 3 returned correct `404`s because `meas:` and the report are written by the functions (`evidence/workflows.md` §5.2, §5.3).

## Evidence

**Deployment.** Minikube, Knative Serving v1.22.1, Kourier v1.22.1, Eventing v1.22.2:

```
$ kubectl get ksvc measurement-api
NAME              URL                                          LATESTCREATED           LATESTREADY             READY   REASON
measurement-api   http://measurement-api.default.example.com   measurement-api-00001   measurement-api-00001   True
```

**Through Kourier** (`kubectl port-forward -n kourier-system svc/kourier 8090:80`):

```
$ curl -H "Host: measurement-api.default.example.com" http://127.0.0.1:8090/health
{"status":"UP","service":"measurement-api"}                                     HTTP 200

$ curl -H "Host: …" -H "Content-Type: application/json" -d '{}' http://127.0.0.1:8090/measurements
{"error":"source_host: Field required"}                                          HTTP 400

$ curl -H "Host: …" -H "Content-Type: application/json" \
    -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,12,13,15],"unit":"ms","timestamp":"2026-01-01T12:00:00Z"}' \
    http://127.0.0.1:8090/measurements
{"job_id":"job-9cb67f93712c4bb8a16e17d012a8dab8","measurement_id":"m-d550539fece942bf99584c41cd76fbe4","status":"queued"}   HTTP 202

$ curl http://127.0.0.1:8090/health        # without the Host header
HTTP 404
```

**Job written before the event, event accepted by the broker** (API log of the same request):

```
INFO httpx: HTTP Request: POST http://broker-ingress.knative-eventing.svc.cluster.local/default/default "HTTP/1.1 202 Accepted"
INFO aic-events: Emitted event id=d6e40794-a7b0-4260-9bd4-bb26fd4154af type=measurement.created source=/measurement-api job_id=job-9cb67f93712c4bb8a16e17d012a8dab8
INFO measurement-api: Accepted job_id=job-9cb67f93712c4bb8a16e17d012a8dab8 measurement_id=m-d550539fece942bf99584c41cd76fbe4 event_type=measurement.created event_id=d6e40794-a7b0-4260-9bd4-bb26fd4154af
```

`redis-cli HGETALL job:job-9cb67f93…` showed `measurement_id m-d550539f…`, `status queued`, and no `meas:` key: the API wrote only the job.

**Workflows A–C**: `evidence/workflows.md`.

- Workflow A: captured on the full cluster (26 Nov, `evidence/raw-object-evidence.md` §1, summarized in `evidence/workflows.md` §1): `202 queued`, then `completed` without `report_id`; `GET /measurements/{id}` with `object_path`; the raw object in the `measurements` bucket.

- Workflow B: captured on the full cluster (30 Nov, `evidence/eventing-trace.md`, summarized in `evidence/workflows.md` §2): `202 queued`, then `stored`, `analyzed` and `completed` in the function logs; the job's `result` with average 17.4 ms, max 45, `anomaly_detected: true`, `quality: critical`. The API's `Accepted … event_id=c6524e61…` line matches the storage function's receive line for the same event ID.

Pending (commands ready in `evidence/workflows.md` §3–§4):

- Workflow C on the Workflow A measurement with `threshold_ms: 25`: average 12.2 ms, `quality: nominal`; `404` on an unknown measurement with no new job in Redis.
- The same report as JSON and as CSV (1 header row, 1 data row).
