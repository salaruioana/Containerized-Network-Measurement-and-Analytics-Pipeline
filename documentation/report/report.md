# Containerized Network Measurement and Analytics Pipeline

**AIC 2026 · Assignment 1 · Group 05 · Report**

| Member | Responsibility |
|---|---|
| Yaron Rüger | Measurement API Gateway |
| Sebastian Hietsch | Measurement Storage Service |
| Attila Léhárt | QoS Analytics Service |
| Ioana Salaru | Report Service |
| Oliver Klager | Infrastructure: Docker Compose, Kubernetes, integration |

Every claim in this report is backed by a file in `evidence/` of our repository. Each file lists the command that produced it (`$ …`) followed by its output; most were produced by `scripts/collect_evidence.sh`, and the request bodies are in `evidence/requests/`. Excerpts below are shortened (…), never edited.

## 1 Architecture

The system receives network measurements over HTTP and processes them asynchronously in a pipeline of four Python services connected by RabbitMQ (Fig. 1). Only the API Gateway speaks HTTP; storage, analytics and report are queue consumers. All state lives outside the services: job state and measurement metadata in Redis, raw measurements and reports in Garage, an S3-compatible object store. A service therefore keeps nothing between two messages and can be restarted or replicated without changing what the system does.

![Architecture](architecture.svg)

**Fig. 1 – Architecture.** Solid arrows: HTTP and messages; A, B, C name the workflow that uses the edge. Dashed arrows: state access. Each consumer reads exactly one queue and publishes to at most one; the gateway publishes to `measurement.created` (A, B) or directly to `measurement.analysis.requested` (C). Dashed outline: the optional error queue `measurement.failed`, to which the storage service publishes failed writes; it has no consumer.

| State | Where | Written by | Read by |
|---|---|---|---|
| Job `job:<job_id>` (hash: `measurement_id`, `status`, `report_id`) | Redis | gateway creates it (and deletes it if publishing fails); storage, analytics and report write only their own fields | gateway |
| Measurement metadata `meas:<measurement_id>` | Redis | storage | gateway, analytics |
| Raw measurement (JSON, immutable) | bucket `measurements`, key `<src>-<dst>/<m-id>.json` | storage | analytics |
| Report with the analysis embedded | bucket `reports`, key `r-<id>.json` | report | gateway |
| CSV representation | nowhere: rendered by the gateway on each request | – | – |

**Table 1 – Where state lives.** The analysis exists exactly once, inside its report; the job only references the report.

The three workflows are three paths through one state machine: **A** (store) `queued → completed`, **B** (store and analyze) `queued → stored → analyzed → completed`, **C** (analyze a stored measurement) `queued → analyzed → completed`, plus one failure status per stage. Every POST answers `202` with `job_id` and `queued` as soon as the broker has confirmed the message; the client then polls `GET /jobs/{job_id}`. Our own interface decisions (message bodies, Redis keys, object keys, acknowledgement rules) are documented in `documentation/INTERFACES.md`.

## 2 Services

### 2.1 Measurement API Gateway

- **Validation first.** FastAPI with Pydantic models: required hosts (only `[A-Za-z0-9._-]`, because they become part of object keys), metric and at least one finite, non-negative sample (`values` is accepted as alias); optional packet counts; `threshold_ms` must be a positive whole number, because the shared result type stores it as an integer. Any violation is `400 {"error": "<field>: <reason>"}` (FastAPI's default 422 is replaced) and creates no job.
- **Job before message.** The gateway mints `job-<uuid4>` (and `m-<uuid4>` for A and B), saves the job as `queued` and only then publishes, so a consumer can never receive a message for a job that does not exist. Messages are persistent and confirmed by the broker. If publishing fails, the job is deleted again and the answer is `503`; Redis or Garage being unreachable is also `503`. Random UUIDs need no coordination, so both gateway replicas mint ids independently.
- **Routing.** A publishes the measurement to `measurement.created` with `analyze: false` and drops any analysis fields, so a store-only job never produces a report; B sends `analyze: true` with `analysis` and `threshold_ms`; C checks `meas:<id>` first (`404` before any job exists) and publishes `{job_id, measurement_id, analysis, threshold_ms}` to `measurement.analysis.requested`.
- **Reads.** `GET /jobs` adds the `result` from the report document; `GET /measurements` returns the metadata; `GET /reports` returns the stored document, or with `?format=csv` renders its `result` as one header and one data row (`text/csv`, booleans as `true`/`false`). Ids without their prefix are `404` without any backend call. The process holds only its settings and clients; its unit tests use read-only fakes that fail on any write of a measurement or report.

### 2.2 Measurement Storage Service

- Consumes `measurement.created` (manual acks, prefetch 1) and validates the message; a malformed one is rejected without requeue.
- Writes the raw JSON to `measurements/<src>-<dst>/<m-id>.json` *first*, then `meas:<id>` including `object_path`, then the job status: `completed` (A), or `stored` plus an analysis request on `measurement.analysis.requested` (B). The key is derived from the id, so a redelivered message overwrites the same object.
- Status changes go through the shared status guard (§3): a redelivery never moves a job backwards, and once the job is past `stored` no second analysis request is published.
- An S3 or Redis write error sets `failed_measurement_storage`, logs the job id, publishes the error to the optional `measurement.failed` queue (no consumer) and acknowledges the message. If the job hash is missing, storage recreates it as `queued` so that the stored measurement stays traceable.

### 2.3 QoS Analytics Service

- Consumes `measurement.analysis.requested`, finds the raw object through `object_path` in `meas:<id>`, computes the result in `qos.py`, sets `analyzed` and publishes the result to `analysis.completed`. It persists nothing.
- **Functions** for samples v[1] … v[n]: average rounded *half up* to one decimal (with `Decimal`, because Python's `round()` rounds half to even); min/max in whole ms; jitter = mean of |v[i] − v[i−1]| (0 for a single sample); packet loss = (sent − min(received, sent)) / sent · 100, only if both counts are present; anomaly if max > `threshold_ms` (default 30) or loss > 5 %; quality `critical` on an anomaly, `nominal` if average ≤ 0.6 · threshold and no loss, else `degraded`. Latency, jitter and throughput measurements are supported; fields of functions that do not apply are omitted.
- **Ordering.** `analyzed` is written *before* publishing; otherwise a fast report service could set `completed` first and be overwritten. A redelivered request for an already completed job is skipped.
- Missing or unreadable measurement, unknown metric → `failed_analysis` and ack (a retry would fail the same way); a request for a job that does not exist is dropped; Redis or broker errors → requeue.

### 2.4 Report Service

- Consumes `analysis.completed`, validates the result against the shared `AnalyticsResult` model and checks that the job exists.
- Derives the report id from the measurement id (`m-a1b2 → r-a1b2`) and writes `{report_id, job_id, measurement_id, result}` to `reports/r-<id>.json`; only afterwards it sets `report_id` and `completed` on the job, so a job never points to a report that does not exist.
- A measurement has exactly one report: a re-analysis or a redelivery overwrites the same object, and its `job_id` names the job that wrote it last. A failed write sets `failed_report_storage` and acknowledges the message.

## 3 State, consistency and delivery semantics

**Field-level writes.** Jobs and metadata are Redis hashes, and every service writes only its own fields with `HSET`. Nothing reads, modifies and writes back a whole record, so two services finishing at the same time cannot overwrite each other's fields.

**Status guard.** All status changes go through one Lua script (`aic_common.redis_state`) that checks the current status and sets the new one atomically inside Redis. A transition is applied only from an allowed predecessor (Table 2); setting the current status again is a no-op.

| New status | Allowed from |
|---|---|
| `stored` | queued |
| `analyzed` | queued (C), stored (B) |
| `completed` | queued (A), stored, analyzed (B, C) |
| `failed_measurement_storage` | queued |
| `failed_analysis` | queued, stored |
| `failed_report_storage` | analyzed |

**Table 2 – Status transitions** enforced by the guard.

**At-least-once delivery.** Consumers acknowledge a message only after their writes and their publish succeeded, so a crash leads to a redelivery, never to lost work. Processing a message twice is harmless: object keys are derived from ids (a second write overwrites instead of adding), repeated status writes are no-ops and backward ones are rejected, and analytics skips completed jobs. Table 3 shows how each outcome is acknowledged.

| Outcome | Storage | Analytics | Report |
|---|---|---|---|
| Success | ack | ack | ack |
| Malformed message (JSON, ids) | reject, no requeue | reject, no requeue | reject, no requeue |
| Work failed, `failed_*` status recorded | ack | ack | ack |
| Job does not exist | recreate job, continue | reject, no requeue | reject, no requeue |
| Redis or broker temporarily unavailable | reject with requeue | reject with requeue | reject with requeue |

**Table 3 – Acknowledgement rules.** A failure that retrying cannot fix is never requeued, so a broken message cannot loop.

**Durability.** Redis runs with `--appendonly yes` on a volume; Garage's metadata and data and RabbitMQ's data (durable queues, persistent messages) are on volumes as well (Compose: named volumes, Kubernetes: PVCs).

## 4 Deployment

### 4.1 Docker Compose

- One multi-stage Dockerfile: a base stage with the dependencies and the shared package `aic_common`, and four targets that add one service each → four images `aic/<service>:local`, one process per container, running as a non-root user. Only the gateway publishes a port (8080).
- Healthchecks for RabbitMQ, Redis, Garage and the gateway; the services start only when the backing services are healthy and the one-shot `garage-init` container has created the buckets (idempotently, through Garage's admin API). Garage runs in single-node mode and imports the shared S3 key from the environment; the services use a provider-agnostic `boto3` client.
- Named volumes for Redis, Garage (metadata, data) and RabbitMQ. All credentials, hosts and ports come from the environment: `.env` if present, otherwise demo defaults in the Compose file (the values of `.env.example`), so a fresh clone starts with `docker compose up --build` alone. `docker compose down` keeps all data, `down -v` resets it.

### 4.2 Kubernetes (Minikube)

- Plain manifests in `k8s/manifests/`, applied in file order into the namespace `aic`: ConfigMaps (shared environment, `garage.toml`), Secrets (S3 and RabbitMQ credentials), the three stateful components, the four services.
- **Redis, Garage and RabbitMQ** each use a `ReadWriteOnce` PVC and the update strategy **`Recreate`**. A rolling update starts the new pod before stopping the old one, so for a moment both would need the same volume: on several nodes the new pod hangs in `Pending`, on a single node two Redis processes would write the same append-only file. `Recreate` stops the old pod first; a short downtime is acceptable for single-instance stores.
- **Replication.** `api-gateway` and `analytics-service` run two replicas, storage and report one. Only the gateway has a Service (NodePort 30080, readiness and liveness probes on `/health`); the consumers pull from RabbitMQ, so nothing connects to them. `garage-init` runs as a Job. Images are loaded with `minikube image load` (`imagePullPolicy: IfNotPresent`).
- `enableServiceLinks: false` on all pods: otherwise Kubernetes injects variables such as `REDIS_PORT=tcp://10.…:6379` for every Service, which would override our own `REDIS_PORT=6379`.
- The gateway is reached through `kubectl port-forward`, which goes through the API server and works with every Minikube driver; the NodePort was checked from inside the node.

## 5 Tests and evidence

### 5.1 Automated tests

**284 unit tests** (`services/tests/`, no stack needed; `fakeredis` including the Lua guard, `moto` or stub S3 clients, mocked channels) cover the QoS functions with edge cases (39), the gateway endpoints and error paths (109), storage (63), the RabbitMQ helper (28), report (15), the analytics consumer (11), the Redis helper (10) and the S3 helper (9). **20 end-to-end tests** (`tests/`) run over HTTP against the running stack: the 6 public tests and 14 of ours (Workflows B and C with the assignment's numbers, report as JSON and CSV, a second analysis of one measurement, Workflow A with analysis fields, 400 and 404). Both suites pass: `evidence/tests/unit.txt`, `evidence/tests/e2e.txt`.

### 5.2 Results

| Requirement | Evidence (`evidence/…`) | Observed |
|---|---|---|
| One command starts the stack; one image per service | `compose/up.txt`, `compose/ps.txt` | all containers up, backing services healthy; four `aic/<service>:local` images |
| Named volumes | `compose/volumes.txt` | Redis, Garage meta and data, RabbitMQ |
| Asynchronous API | `api/workflow-a/b/c.txt` | every POST answered `202` with status `queued` |
| Workflow A | `api/workflow-a.txt` | `completed`, no `report_id`; metadata with `object_path` |
| Workflow B | `api/workflow-b.txt` | avg 17.4, min 9, max 45, jitter 18.0, anomaly, `critical`; `report_id` derived from the measurement |
| Workflow C (threshold 25) | `api/workflow-c.txt` | avg 12.2, min 10, max 15, no anomaly, `nominal` |
| Each status names a stage | `drills/stages.txt` | `stored` with 1 message waiting → `analyzed` with 1 message waiting → `completed` (Fig. 3) |
| Report as JSON and CSV | `api/report.txt` | same values; `text/csv`, 1 header + 1 data row (Fig. 4) |
| Analyzing twice: no second artifact | `api/duplicates.txt` | same `report_id`; report names the second job; 1 object |
| Redelivery after a crash before the ack | `drills/redelivery.txt` | storage exits after writing, before the ack; message redelivered; job `completed`, 1 object |
| 400 / 404 | `api/errors.txt` | 4 invalid bodies and an unknown format → 400; unknown job, measurement, report, and Workflow C on an unknown measurement → 404 |
| 503 and rollback | `api/errors.txt` | RabbitMQ stopped → 503; 11 job keys before and after (Fig. 5) |
| Failure statuses | `drills/failed-*.txt` | Garage stopped → `failed_measurement_storage`; unknown metric → `failed_analysis`; Garage stopped after analysis → `failed_report_storage` |
| Messages pass through RabbitMQ | `rabbitmq/*` | 4 durable queues; one consumer per pipeline queue, none on `measurement.failed`; one job in all four logs within 25 ms (Fig. 2, 6) |
| Object storage | `storage/*.txt` | raw JSON and report document downloaded; 8 + 8 objects; 0 CSV objects |
| Redis and durability | `redis/state.txt`, `redis/durability.txt` | `appendonly yes`; job hash = `measurement_id`, `status`, `report_id`; job, measurement and report survive a Redis restart, a Garage restart and `down`/`up`; 404 after `down -v` |
| Replicas (Compose) | `compose/replicas.txt` | 6 analyses split 3 / 3 over `analytics-service-1` and `-2` |
| Ping script | `api/simulator.txt`, `k8s/simulator.txt` | 2 × 6 requests, all `202` |
| Kubernetes deployment | `k8s/apply.txt`, `k8s/get.txt`, `k8s/dashboard-*.png` | all Deployments available, `garage-init` complete, 4 PVCs bound, `Recreate` for the stateful ones, NodePort 30080 (Fig. 7) |
| Gateway reachable; end to end on Kubernetes | `k8s/health.txt`, `k8s/workflow-b.txt` | UP via port-forward and via NodePort; Workflow B `completed` with the same result as on Compose |
| Replicas (Kubernetes) | `k8s/replica-logs.txt` | 7 analyses split 3 / 4 over the two analytics pods |

**Table 4 – Testing requirements, evidence and results.**

### 5.3 Selected evidence

```text
$ curl -s -w '\nHTTP %{http_code}' -X POST 'http://localhost:8080/measurements/analyze' -H 'Content-Type: application/json' -d @evidence/requests/workflow-b.json
{"job_id":"job-d39471ecf7e440719a1c253073cc2b60","measurement_id":"m-9b7eb3edad2242e784541a18da834b99","status":"queued"}
HTTP 202
$ docker compose logs --no-color api-gateway storage-service analytics-service report-service | grep 'job-d39471ecf7e440719a1c253073cc2b60'
report-service-1  | 2026-11-06 22:34:09,602 INFO report-service: Received analysis.completed for job job-d3947…
report-service-1  | 2026-11-06 22:34:09,610 INFO report-service: Job job-d3947… completed
storage-service-1  | 2026-11-06 22:34:09,585 INFO storage-service: Consumed storage job job-d3947… for measurement m-9b7eb…
storage-service-1  | 2026-11-06 22:34:09,589 INFO storage-service: Stored raw measurement m-9b7eb… at measurements/h1-h3/m-9b7eb….json (job job-d3947…)
storage-service-1  | 2026-11-06 22:34:09,591 INFO storage-service: Saved metadata in Redis for m-9b7eb… at meas:m-9b7eb… (job job-d3947…)
storage-service-1  | 2026-11-06 22:34:09,591 INFO storage-service: Marked job job-d3947… as stored
storage-service-1  | 2026-11-06 22:34:09,593 INFO storage-service: Published analysis request for job job-d3947… (measurement m-9b7eb…) to measurement.analysis.requested
analytics-service-1  | 2026-11-06 22:34:09,601 INFO analytics-service: Job job-d3947… analyzed (critical), result published
api-gateway-1        | INFO:api-gateway:Accepted job job-d3947… for measurement m-9b7eb…
api-gateway-1        | INFO:     172.18.0.1:44060 - "GET /jobs/job-d3947… HTTP/1.1" 200 OK
…
$ curl -s -w '\nHTTP %{http_code}' 'http://localhost:8080/jobs/job-d39471ecf7e440719a1c253073cc2b60'
{"job_id":"job-d3947…","measurement_id":"m-9b7eb…","status":"completed","report_id":"r-9b7eb3edad2242e784541a18da834b99","result":{"measurement_id":"m-9b7eb…","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":17.4,"min_latency_ms":9,"max_latency_ms":45,"jitter_ms":18.0,"threshold_ms":30,"anomaly_detected":true,"quality":"critical"}}
HTTP 200
```

**Fig. 2 – Workflow B through all four services** (`api/workflow-b.txt`, `rabbitmq/one-job-through-all-services.txt`). The POST returns `queued` at once; storage, analytics and report hand the job on through the three queues within 25 ms (Compose prints the logs service by service; the timestamps give the order); the job response joins the result from the report.

```text
$ docker compose stop analytics-service report-service
…
$ curl -s -w '\nHTTP %{http_code}' -X POST 'http://localhost:8080/measurements/analyze' -H 'Content-Type: application/json' -d @evidence/requests/workflow-b.json
{"job_id":"job-aca3df1b75ee44d28cca368e0d48c595","measurement_id":"m-c1306df626d14820a1e28ed8fe9dc77c","status":"queued"}
HTTP 202
$ curl -s -w '\nHTTP %{http_code}' 'http://localhost:8080/jobs/job-aca3df1b75ee44d28cca368e0d48c595'
{"job_id":"job-aca3df1b75ee44d28cca368e0d48c595","measurement_id":"m-c1306df626d14820a1e28ed8fe9dc77c","status":"stored"}
HTTP 200
$ docker compose exec -T rabbitmq rabbitmqctl list_queues name messages consumers
…
measurement.analysis.requested	1	0
measurement.created	0	1
measurement.failed	0	0
analysis.completed	0	0
$ docker compose start analytics-service
…
$ curl -s -w '\nHTTP %{http_code}' 'http://localhost:8080/jobs/job-aca3df1b75ee44d28cca368e0d48c595'
{"job_id":"job-aca3df1b75ee44d28cca368e0d48c595","measurement_id":"m-c1306df626d14820a1e28ed8fe9dc77c","status":"analyzed"}
HTTP 200
$ docker compose exec -T rabbitmq rabbitmqctl list_queues name messages consumers
…
measurement.analysis.requested	0	1
measurement.created	0	1
measurement.failed	0	0
analysis.completed	1	0
$ docker compose start report-service
…
$ curl -s -w '\nHTTP %{http_code}' 'http://localhost:8080/jobs/job-aca3df1b75ee44d28cca368e0d48c595'
{"job_id":"job-aca3df1b75ee44d28cca368e0d48c595","measurement_id":"m-c1306df626d14820a1e28ed8fe9dc77c","status":"completed","report_id":"r-c1306df626d14820a1e28ed8fe9dc77c","result":{…}}
HTTP 200
```

**Fig. 3 – Each status names a pipeline stage** (`drills/stages.txt`). With analytics and report stopped, the job stays `stored` and its message waits in `measurement.analysis.requested`; starting the services one by one moves it to `analyzed` and `completed`. Nothing is lost while a consumer is down.

```text
$ curl -s -i 'http://localhost:8080/reports/r-75ba74f528a74854918e69fed43c96f1?format=csv'
HTTP/1.1 200 OK
…
content-type: text/csv; charset=utf-8

measurement_id,metric,unit,sample_count,average_latency_ms,min_latency_ms,max_latency_ms,jitter_ms,threshold_ms,anomaly_detected,quality
m-75ba74f528a74854918e69fed43c96f1,latency,ms,5,12.2,10,15,1.8,25,false,nominal
$ docker compose exec -T api-gateway python - < scripts/list_buckets.py | grep -ci 'csv'
0
$ docker compose exec -T redis redis-cli HGETALL job:job-d39471ecf7e440719a1c253073cc2b60
measurement_id
m-9b7eb3edad2242e784541a18da834b99
status
completed
report_id
r-9b7eb3edad2242e784541a18da834b99
```

**Fig. 4 – One report, two representations; references, not copies** (`api/report.txt`, `storage/buckets.txt`, `redis/state.txt`). The CSV is rendered on read, the bucket holds no CSV, and the job hash holds only references.

```text
$ docker compose exec -T redis sh -c "redis-cli --scan --pattern 'job:*' | wc -l"
11
$ docker compose stop rabbitmq
 Container measurement-pipeline-rabbitmq-1 Stopping
 Container measurement-pipeline-rabbitmq-1 Stopped
$ curl -s -w '\nHTTP %{http_code}' -X POST 'http://localhost:8080/measurements' -H 'Content-Type: application/json' -d @evidence/requests/workflow-a.json
{"error":"message broker unavailable"}
HTTP 503
$ docker compose exec -T redis sh -c "redis-cli --scan --pattern 'job:*' | wc -l"
11
$ docker compose start rabbitmq
```

**Fig. 5 – 503 with rollback** (`api/errors.txt`). The job saved before the failed publish is deleted again; no job is left in `queued`.

![RabbitMQ management UI](img/rabbitmq-queues.png)

**Fig. 6 – RabbitMQ management UI during a simulator run** (`rabbitmq/management-ui.png`). The pipeline queues are durable (D) and have one consumer each; every message is published, delivered and acknowledged at the same rate, nothing waits or stays unacknowledged. The error queue `measurement.failed` has no consumer.

```text
$ kubectl get pods,deployments,services,pvc,jobs -n aic -o wide
NAME                                     READY   STATUS      RESTARTS …
pod/analytics-service-6f58ffc4b5-7j8dv   1/1     Running     0 …
pod/analytics-service-6f58ffc4b5-cxqmm   1/1     Running     0 …
pod/api-gateway-77c5c7c47d-fw4lc         1/1     Running     0 …
pod/api-gateway-77c5c7c47d-xrl2w         1/1     Running     0 …
pod/garage-8654754cfb-qhtq5              1/1     Running     0 …
pod/garage-init-6sr9g                    0/1     Completed   0 …
pod/rabbitmq-7475fbc66d-k8fxk            1/1     Running     1 (44s ago) …
pod/redis-7696688b9b-4kqdl               1/1     Running     0 …
pod/report-service-5b6cbd874f-b5x42      1/1     Running     0 …
pod/storage-service-f99db6478-4lprt      1/1     Running     0 …

NAME                                READY   UP-TO-DATE   AVAILABLE …
deployment.apps/analytics-service   2/2     2            2 …
deployment.apps/api-gateway         2/2     2            2 …
deployment.apps/garage              1/1     1            1 …
deployment.apps/rabbitmq            1/1     1            1 …
deployment.apps/redis               1/1     1            1 …
deployment.apps/report-service      1/1     1            1 …
deployment.apps/storage-service     1/1     1            1 …

NAME                  TYPE        CLUSTER-IP       EXTERNAL-IP   PORT(S) …
service/api-gateway   NodePort    10.100.78.43     <none>        8080:30080/TCP …
service/garage        ClusterIP   10.104.43.118    <none>        3900/TCP,3903/TCP …
service/rabbitmq      ClusterIP   10.101.46.126    <none>        5672/TCP,15672/TCP …
service/redis         ClusterIP   10.107.134.247   <none>        6379/TCP …

NAME                                  STATUS …
persistentvolumeclaim/garage-data     Bound …
persistentvolumeclaim/garage-meta     Bound …
persistentvolumeclaim/rabbitmq-data   Bound …
persistentvolumeclaim/redis-data      Bound …

NAME                    STATUS     COMPLETIONS …
job.batch/garage-init   Complete   1/1 …
```

```text
$ kubectl get deployments -n aic -o custom-columns=NAME:.metadata.name,REPLICAS:.spec.replicas,STRATEGY:.spec.strategy.type
NAME                REPLICAS   STRATEGY
analytics-service   2          RollingUpdate
api-gateway         2          RollingUpdate
garage              1          Recreate
rabbitmq            1          Recreate
redis               1          Recreate
report-service      1          RollingUpdate
storage-service     1          RollingUpdate
$ kubectl logs -n aic -l app=analytics-service --prefix --tail=-1 | grep ' analyzed ' | tail -n 12
[pod/analytics-service-6f58ffc4b5-7j8dv/analytics-service] 2026-11-06 23:04:03,673 INFO analytics-service: Job job-ca9cd… analyzed (critical), result published
…
[pod/analytics-service-6f58ffc4b5-cxqmm/analytics-service] 2026-11-06 23:04:00,960 INFO analytics-service: Job job-44bb9… analyzed (critical), result published
…
```

**Fig. 7 – Kubernetes** (`k8s/get.txt`, `k8s/replica-logs.txt`; the same state is shown in `k8s/dashboard-*.png`). All Deployments are available and gateway and analytics run two replicas; RabbitMQ restarted once at startup (§6); the four PVCs are bound and the `garage-init` Job has completed. The stateful components use `Recreate`, and both analytics pods take work from the same queue.

## 6 Limitations, lessons and use of AI

- **RabbitMQ restarted once on Minikube** (`k8s/get.txt`). On the first start with an empty volume, the readiness probe (`rabbitmq-diagnostics ping`, run as root) created the Erlang cookie before the slow-starting broker did; the broker, running as user `rabbitmq`, could not read it (`eacces`) and exited. Kubernetes restarted it, the image's entrypoint fixed the file ownership, and it has been stable since. Fix: a TCP readiness probe on the AMQP port. The Compose healthcheck uses the same command; there the race did not occur.
- **Port-forward pins one pod.** `kubectl port-forward` forwards to a single pod, so all requests in `k8s/replica-logs.txt` reached one gateway replica; traffic through the Service (ClusterIP, NodePort) is balanced over both. Both analytics replicas visibly share the queue.
- **Scope.** Dropped messages are only logged (no dead-letter queue); the recommended `errors` bucket is created but unused, because failures are recorded as `failed_*` statuses and most of them occur while Garage itself is down; Redis, RabbitMQ and Garage run as single instances, replication is limited to the stateless services.
- **Use of AI.** We used an AI assistant (Claude) to turn the assignment into GitLab issues, for drafts and code snippets, for reviews that found logical errors, for test-case suggestions, for questions about the technologies, and for a first draft of this report from our evidence. All of it was reviewed, tested and adapted by us; details are in `documentation/AI_USAGE.md`.
