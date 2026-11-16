# Serverless Network Measurement and Analytics Pipeline with Knative

## Context

In Assignment 1, you deployed a distributed backend using containerized services. The ping script from the template submitted network measurements to an API Gateway, and RabbitMQ connected the storage, analytics, and report services asynchronously.

In this assignment, you will deploy the same application contract as a **serverless, event-driven system** using **Knative Serving** and **Knative Eventing**. The public endpoints, data ownership, analytics rules, job lifecycle, and three workflows remain consistent with Assignment 1. The deliberate architectural change is the event transport and deployment model:

- RabbitMQ queues become CloudEvents routed by a Knative Broker and Triggers.
- Long-running worker Deployments become Knative Services that can scale to zero.
- The API remains the only public HTTP service.
- Redis and S3-compatible object storage remain external, persistent state.

The objective is not to redesign the application. It is to learn what changes, and what must stay stable, when a containerized event-driven pipeline becomes serverless.

---

## Learning Objectives

After completing this assignment, students should be able to:

- Deploy containerized applications with **Knative Serving**.
- Route CloudEvents with a Knative **Broker** and **Triggers**.
- Preserve an application contract while changing its messaging infrastructure.
- Explain the difference between RabbitMQ delivery and the in-memory Knative Broker used in this assignment.
- Keep functions stateless and place shared mutable state in **Redis**.
- Store durable artifacts in **Garage**, an S3-compatible object store.
- Design idempotent handlers for at-least-once event delivery.
- Observe scale-to-zero, scale-from-zero, and cold starts.
- Trace one request across an event-driven distributed system.

---

(a2-starting-template)=
## Starting Template

Start from the template. It contains the four function skeletons, the wire contract in
`CONTRACT.md`, the ping simulator that generates the measurements, a Bruno collection for the API,
a unit test suite for the analytics that is red until you implement them, and the install and
build scripts with the pinned Knative versions. The files under `knative/` and `k8s/` are empty, and
every handler raises: that part is the assignment. **All services must be implemented in Python.**

```{raw} html
<a class="download-card" href="_static/knative-pipeline-template.zip" download>
  <span>
    <span class="download-card-title">Starting template (ZIP, 41&nbsp;KB)</span>
    <span class="download-card-meta">Function skeletons, ping simulator, Bruno collection, install scripts, empty Knative and Kubernetes files</span>
  </span>
</a>
```

Read `CONTRACT.md` first. The endpoints, the CloudEvent types, the job statuses and the analytics
results in it are fixed, because the provided tests and the grading tests check them. Everything else
is your design.

---

## System Overview

Students must implement four application services:

1. Measurement API Service
2. Storage Function
3. Analytics Function
4. Report Function

The system must follow the general architecture below. Every event passes through the Knative Broker, and a Trigger routes it to the function that subscribes to its type.

::::{container} centered
```{mermaid}
flowchart TD
    client["Ping Script"]
    api["Measurement<br/>API Service"]
    redis[("Redis")]
    e1(["measurement.created"])
    storage["Storage<br/>Function"]
    e2(["measurement.analysis.requested"])
    analytics["Analytics<br/>Function"]
    e3(["analysis.completed"])
    report["Report<br/>Function"]
    garage[("Garage")]

    client --> api
    api -.-> redis
    api --> e1
    api --> e2
    e1 --> storage
    storage --> e2
    report --> garage
    storage --> garage
    e2 --> analytics
    analytics --> e3
    e3 --> report
    report -.-> redis
```
::::

Workflow C enters the same analytics stage through `measurement.analysis.requested` and does not call the Storage Function.

Only the Measurement API Service is public. The three functions receive HTTP requests from Knative Eventing, but they are not public application APIs. A client must never call a function directly, and one function must never call another function directly.

### Architectural constraints

These constraints apply to the whole system and are part of the grading:

- **Single responsibility:** the API validates and coordinates; storage owns raw measurements and measurement metadata; analytics computes results; report generation owns report persistence.
- **Stateless services:** no service may keep job or measurement state only in process memory. Restarting a pod or running a second replica must not change observable behavior.
- **Fixed state placement:** Redis stores mutable job and measurement metadata. Garage stores raw measurements and report documents. The analytics result travels in `analysis.completed` and is persisted inside the report document.
- **Artifact updates:** raw measurements are immutable once stored. Re-analyzing a measurement may replace its report at the same derived `report_id`.
- **Durable state:** Redis and Garage use persistent volumes. Scaling a function to zero must not lose state.
- **Asynchronous public API:** write endpoints return as soon as the initial event has been accepted by the Broker. Clients learn the outcome by polling `GET /jobs/{job_id}`.
- **Idempotent handlers:** Knative Eventing is at-least-once. Processing the same event twice must not create duplicate artifacts or corrupt state.

---

## Required Components

### Measurement API Service

The Measurement API Service is the only public entry point. Deploy it as a Knative Service.

#### Required endpoints

The endpoint contract is the same as Assignment 1:

```text
POST /measurements
POST /measurements/analyze
POST /measurements/{measurement_id}/analyze
GET  /jobs/{job_id}
GET  /measurements/{measurement_id}
GET  /reports/{report_id}
GET  /health
```

`GET /reports/{report_id}` returns JSON by default. `GET /reports/{report_id}?format=csv` renders the same stored report as CSV. CSV is a representation generated on read; it must not be stored as a second report object.

#### Responsibilities

The Measurement API Service must:

- Accept and validate JSON requests.
- Create `measurement_id` and `job_id` values.
- Create the Redis job record before emitting an event.
- Emit `measurement.created` for Workflows A and B.
- Emit `measurement.analysis.requested` for Workflow C.
- Return an immediate `202 Accepted` response containing `job_id`, `measurement_id`, and `status: queued`.
- Serve job state, measurement metadata, and reports.
- Never store a raw measurement, compute an analysis, or write a report.

#### Error responses

Every failure answers `{"error": "..."}` with the matching status:

| Status | When |
|---|---|
| 400 | Invalid request body. No job is created |
| 404 | Unknown measurement, job or report |
| 503 | The broker did not accept the event |

If the service writes the job record and then fails to emit its event, it has to remove that job
again instead of leaving it stuck in `queued`.

#### Read response contracts

`GET /health` returns:

```json
{
  "status": "UP",
  "service": "measurement-api"
}
```

`GET /measurements/{measurement_id}` returns stored metadata, not a second copy of the raw samples:

```json
{
  "measurement_id": "m-001",
  "source_host": "h1",
  "target_host": "h2",
  "metric": "latency",
  "timestamp": "2026-06-22T10:00:00Z",
  "object_path": "measurements/h1-h2/m-001.json",
  "status": "stored"
}
```

`GET /reports/{report_id}` returns the stored report representation shown in Section 4.4. `GET /jobs/{job_id}` returns the job fields and, once `report_id` exists, joins the report's `result` into the response. It must not copy the result into Redis.

---

### Storage Function

Deploy the Storage Function as a private Knative Service. A Trigger delivers only `measurement.created` events to it.

The Storage Function must:

- Parse and validate the CloudEvent.
- Store the normalized raw measurement in the `measurements` Garage bucket.
- Save measurement metadata in Redis.
- Use a deterministic object key such as `h1-h2/m-001.json`.
- Mark a store-only job `completed`.
- For Workflow B, mark the job `stored` and emit `measurement.analysis.requested`.
- On failure, mark the job `failed_measurement_storage` and optionally emit `measurement.failed`.

The Storage Function is the only writer of measurement metadata.

`measurement.created` is always emitted by the API and always consumed by Storage. Its `analyze_after` field controls what Storage does next:

- `analyze_after: false`: store the measurement, mark the job `completed`, and emit no follow-up event.
- `analyze_after: true`: store the measurement, mark the job `stored`, and emit `measurement.analysis.requested`.

Example Garage location:

```text
measurements/h1-h2/m-001.json
```

---

### Analytics Function

Deploy the Analytics Function as a private Knative Service. One Trigger delivers `measurement.analysis.requested` events. Storage produces this event for Workflow B, and the Measurement API produces it directly for Workflow C. Both producers use the same data contract.

The function must:

- Retrieve the raw measurement from Garage.
- Run the requested analysis.
- Mark the job `analyzed` after successful computation.
- Emit `analysis.completed` with the complete result.
- Persist no report or separate analysis object.
- On failure, mark the job `failed_analysis` and optionally emit `measurement.failed`.

#### Required latency analytics

For latency samples `v1 ... vn`, calculate:

```text
average = sum(values) / n
minimum = min(values)
maximum = max(values)
jitter  = sum(abs(values[i] - values[i-1])) / (n - 1)
```

For one sample, jitter is `0`. Round averages and jitter to one decimal place using round-half-up; round latency bounds to whole milliseconds.

The anomaly rule is:

```text
anomaly_detected = max_latency_ms > threshold_ms
```

One sample over the threshold is enough to mark the batch anomalous. The average does not decide the anomaly. If a request omits `threshold_ms`, the default is **30 ms**.

Packet loss has its own rule, and the unit test suite in the template grades it:

```text
packet_loss_percent = (sent - min(received, sent)) / sent * 100
```

Compute it only when the request carried both counts, because a missing count is not zero loss. Loss above **5%** is an anomaly as well, so either condition alone is enough.

The quality rule is the same as Assignment 1:

| Quality | Condition |
|---|---|
| `critical` | `anomaly_detected` is true |
| `nominal` | No anomaly, average at or below 60% of `threshold_ms`, and any measured packet loss is zero |
| `degraded` | Every other case without an anomaly |

Any nonzero packet loss keeps a batch out of `nominal`. If packet-loss information is unavailable, classify using the available latency metrics; missing counts do not imply actual packet loss.

---

### Report Function

Deploy the Report Function as a private Knative Service. Its Trigger delivers `analysis.completed` events.

The Report Function must:

- Validate the event data.
- Derive `report_id` from `measurement_id`: `m-a1b2` becomes `r-a1b2`.
- Store one JSON report in the `reports` Garage bucket.
- Embed the analysis result in the report.
- Record `job_id`, `measurement_id`, `measurement_timestamp`, and `generated_at`.
- Attach `report_id` to the Redis job and mark the job `completed`.
- On failure, mark the job `failed_report_storage` and optionally emit `measurement.failed`.

The Report Function stores reports; the Measurement API Service serves them. The Report Function must not expose a separate public report API.

Deriving the report ID from the measurement makes redelivery and re-analysis idempotent. Re-analyzing one measurement rewrites the same report object and records the most recent producing `job_id`.

Example report:

```json
{
  "report_id": "r-001",
  "job_id": "job-002",
  "measurement_id": "m-001",
  "measurement_timestamp": "2026-06-22T10:00:00Z",
  "generated_at": "2026-06-22T10:00:03Z",
  "result": {
    "measurement_id": "m-001",
    "metric": "latency",
    "unit": "ms",
    "sample_count": 5,
    "average_latency_ms": 17.4,
    "min_latency_ms": 9,
    "max_latency_ms": 45,
    "jitter_ms": 18.0,
    "threshold_ms": 30,
    "anomaly_detected": true,
    "quality": "critical"
  }
}
```

Example object location:

```text
reports/r-001.json
```

---

### Knative Broker and Triggers

Use a default `MTChannelBasedBroker` backed by `InMemoryChannel`. Configure retries and backoff in the Broker delivery specification.

Example Broker:

```yaml
apiVersion: eventing.knative.dev/v1
kind: Broker
metadata:
  name: default
  namespace: default
  annotations:
    eventing.knative.dev/broker.class: MTChannelBasedBroker
spec:
  delivery:
    retry: 5
    backoffPolicy: exponential
    backoffDelay: PT0.5S
```

Installing `in-memory-channel.yaml` followed by `mt-channel-broker.yaml` as specified in Section 6.1 configures the MTChannelBasedBroker to use `messaging.knative.dev/v1`, kind `InMemoryChannel`.

**Durability warning:** InMemoryChannel does not persist events and does not guarantee ordering. This is a deliberate contrast with Assignment 1, where durable RabbitMQ queues survive a broker restart.

#### Required event types

Trigger filters compare CloudEvent `type` byte-for-byte. A typo can still produce `202 Accepted` at the Broker while the event is routed nowhere. Use these exact strings:

| CloudEvent type | Producer | Consumer | Workflow |
|---|---|---|---|
| `measurement.created` | Measurement API | Storage Function | A and B |
| `measurement.analysis.requested` | Storage Function or Measurement API | Analytics Function | B and C |
| `analysis.completed` | Analytics Function | Report Function | B and C |
| `measurement.failed` | Any function, optional | No consumer in the minimal solution | Failures |

`measurement.failed` is intentionally unconsumed in the minimal solution. Students may add an error logger or dead-letter sink, but must then document and deploy its Trigger.

#### Delivery and acknowledgement

A function returns a successful HTTP status only after its durable local write has succeeded and any required outgoing event has been accepted by the Broker. A transient dependency failure should return a non-success status so Knative can retry. A permanently malformed event should be logged with its CloudEvent metadata and acknowledged without retrying forever. Because a timeout can occur after the Broker accepted an event, every handler must remain safe under redelivery.

#### CloudEvent envelope

Emit CloudEvents in binary HTTP mode with at least:

```text
specversion: 1.0
id:          unique event id
type:        one exact type from the table
source:      /measurement-api, /storage-function, /analytics-function or /report-function
datacontenttype: application/json
data:        JSON body defined below
```

Pin the Python SDK in every relevant `requirements.txt`:

```text
cloudevents>=1.10,<2
```

CloudEvents 2.x removed `cloudevents.http`; leaving the version unbounded can cause a runtime import failure.

#### Event data contracts

All timestamps below are the authoritative measurement timestamp except the failure timestamp, which records when the failure occurred.

##### `measurement.created`

```json
{
  "job_id": "job-001",
  "measurement_id": "m-001",
  "timestamp": "2026-06-22T10:00:00Z",
  "payload": {
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values": [10, 11, 13, 12, 15],
    "unit": "ms"
  },
  "analyze_after": false
}
```

For Workflow A, `analysis` and `threshold_ms` are omitted. For Workflow B, set `analyze_after` to `true` and include `analysis` plus the effective `threshold_ms`.

##### `measurement.analysis.requested`

Storage emits this body after storing a Workflow B measurement with `analyze_after: true`. The API emits the same body for Workflow C:

```json
{
  "job_id": "job-002",
  "measurement_id": "m-002",
  "timestamp": "2026-06-22T10:00:00Z",
  "object_key": "h1-h3/m-002.json",
  "analysis": "latency_summary",
  "threshold_ms": 30
}
```

`object_key` is the key inside the `measurements` bucket. A public `object_path` may be rendered as `measurements/{object_key}` in measurement metadata, but the two names must not be interchanged.

##### `analysis.completed`

```json
{
  "job_id": "job-002",
  "measurement_id": "m-002",
  "timestamp": "2026-06-22T10:00:00Z",
  "result": {
    "measurement_id": "m-002",
    "metric": "latency",
    "unit": "ms",
    "sample_count": 5,
    "average_latency_ms": 17.4,
    "min_latency_ms": 9,
    "max_latency_ms": 45,
    "jitter_ms": 18.0,
    "threshold_ms": 30,
    "anomaly_detected": true,
    "quality": "critical"
  }
}
```

##### `measurement.failed`

```json
{
  "job_id": "job-002",
  "measurement_id": "m-002",
  "timestamp": "2026-06-22T10:00:03Z",
  "stage": "analytics",
  "error": "raw measurement missing"
}
```

---

### Object Storage: Garage

Use **Garage v2.3.0** as the S3-compatible object store. Create these buckets:

```text
measurements
reports
```

Garage holds raw measurement JSON and report JSON. It does not hold job state, and no CSV objects should be stored.

#### Garage-specific requirements

- Pin the server image to `dxflrs/garage:v2.3.0`.
- A fresh node needs a cluster layout and access key. Garage v2.3.0 supports `--single-node --default-access-key` for this bootstrap; those flags do not exist in v2.2.0.
- The template uses `boto3` as the S3 client, because Garage speaks plain S3 and has no Python SDK of its own. Do not install the unrelated `garage` Python package.
- Pass `region_name=` to the client, matching `s3_region` in `garage.toml`. Otherwise requests are signed for `us-east-1` and fail with `AuthorizationHeaderMalformed`. Garage is reached by a bare hostname, so the client also needs path-style addressing.
- `rpc_secret` must be exactly 32 bytes expressed as hexadecimal, for example from `openssl rand -hex 32`.
- The S3 secret key must contain at least 16 characters.
- Garage has no MinIO-style web console. Demonstrate stored objects through the S3 client, Garage CLI, or downloaded objects.

Garage and Redis must use persistent volumes. On Fedora or RHEL with SELinux, bind-mounted data directories need `:Z` or `:z` labels.

---

### Redis State Contract

Redis is required; in-memory job tracking and alternative databases do not satisfy this assignment.

Use these logical records:

| Key | Required fields |
|---|---|
| `job:{job_id}` | `measurement_id`, `status`; optional `report_id` and `error` |
| `meas:{measurement_id}` | `source_host`, `target_host`, `metric`, `timestamp`, `object_key`, `object_path`, `status` |

Redis hashes are recommended because each function can update only the fields it owns. An update must not create a partial record for an unknown job.

The analysis result must not be duplicated in Redis. It is carried in `analysis.completed`, stored once in the report object, and joined into `GET /jobs/{job_id}` when `report_id` exists.

#### Job lifecycle

| Status | Meaning |
|---|---|
| `queued` | API created the job and emitted its first event |
| `stored` | Storage completed and analysis is next |
| `analyzed` | Analytics completed and report generation is next |
| `completed` | Terminal success; storage-only job finished or report was stored |
| `failed_measurement_storage` | Storage failed |
| `failed_analysis` | Analysis or its handoff failed |
| `failed_report_storage` | Report persistence failed |

Successful transitions are:

```text
Workflow A: queued -> completed
Workflow B: queued -> stored -> analyzed -> completed
Workflow C: queued -> analyzed -> completed
```

This lifecycle deliberately follows Assignment 1. The Knative transport does not rename application states.

---

## Required Workflows

### Workflow A: Store Measurement Only

Request:

```text
POST /measurements
Content-Type: application/json
```

```json
{
  "source_host": "h1",
  "target_host": "h2",
  "metric": "latency",
  "values_ms": [10, 11, 13, 12, 15],
  "timestamp": "2026-06-22T10:00:00Z"
}
```

Processing:

1. The API validates and normalizes the request.
2. It creates `measurement_id` and `job_id` and stores a `queued` job.
3. It emits `measurement.created` with `analyze_after: false`.
4. The Storage Function stores the measurement and metadata.
5. Storage marks the job `completed`; it emits no analytics event.

Initial `202` response:

```json
{
  "job_id": "job-001",
  "measurement_id": "m-001",
  "status": "queued"
}
```

Final job:

```json
{
  "job_id": "job-001",
  "measurement_id": "m-001",
  "status": "completed"
}
```

---

### Workflow B: Store Measurement and Analyze It

Request:

```text
POST /measurements/analyze
Content-Type: application/json
```

```json
{
  "source_host": "h1",
  "target_host": "h3",
  "metric": "latency",
  "values_ms": [10, 11, 9, 45, 12],
  "timestamp": "2026-06-22T10:00:00Z",
  "analysis": "latency_summary",
  "threshold_ms": 30
}
```

Processing:

1. The API validates the measurement and analysis request.
2. It creates the IDs, saves the `queued` job, and emits `measurement.created` with `analyze_after: true`.
3. Storage saves the raw measurement and metadata, marks the job `stored`, and emits `measurement.analysis.requested`.
4. Analytics reads the object, computes the result, marks the job `analyzed`, and emits `analysis.completed`.
5. Report derives `report_id` from `measurement_id`, stores the report, attaches `report_id`, and marks the job `completed`.

Initial `202` response:

```json
{
  "job_id": "job-002",
  "measurement_id": "m-002",
  "status": "queued"
}
```

Final job:

```json
{
  "job_id": "job-002",
  "measurement_id": "m-002",
  "status": "completed",
  "report_id": "r-002",
  "result": {
    "average_latency_ms": 17.4,
    "min_latency_ms": 9,
    "max_latency_ms": 45,
    "threshold_ms": 30,
    "anomaly_detected": true,
    "quality": "critical"
  }
}
```

---

### Workflow C: Analyze an Already Stored Measurement

The measurement must already exist. If it does not, the API returns `404` before creating a job.

Request:

```text
POST /measurements/{measurement_id}/analyze
Content-Type: application/json
```

```json
{
  "analysis": "latency_summary",
  "threshold_ms": 25
}
```

Processing:

1. The API verifies `measurement_id`, creates a new job, and emits `measurement.analysis.requested` using the stored measurement timestamp and object key.
2. Analytics retrieves the existing measurement, computes the result, marks the job `analyzed`, and emits `analysis.completed`.
3. Report derives the same report ID from the measurement, overwrites the report idempotently, attaches `report_id` to the new job, and marks it `completed`.

Final job:

```json
{
  "job_id": "job-003",
  "measurement_id": "m-001",
  "status": "completed",
  "report_id": "r-001",
  "result": {
    "average_latency_ms": 12.2,
    "min_latency_ms": 10,
    "max_latency_ms": 15,
    "threshold_ms": 25,
    "anomaly_detected": false,
    "quality": "nominal"
  }
}
```

---

## Knative Environment and Deployment

### Required environment

Use Minikube with:

- At least 4 CPUs and 6 GB RAM.
- The Docker driver.
- Kubernetes compatible with the pinned Knative releases.

Install these versions:

| Component | Version |
|---|---|
| Knative Serving | `v1.22.1` |
| Knative Eventing | `v1.22.2` |
| Kourier | `v1.22.1` |

The recommended approach is to provide and run `scripts/install-knative.sh`. The script must apply resources in this order:

1. Serving CRDs and Serving core.
2. Kourier.
3. Serving configuration patches.
4. Eventing CRDs and Eventing core.
5. InMemoryChannel.
6. MTChannelBasedBroker.

The two configuration patches can race the Knative webhook and fail with `connection refused`. The installation script should retry them up to 12 times with a 5-second delay.

### Local images

Knative may try to resolve ordinary local tags against a registry even when `imagePullPolicy: Never` is present, leaving a Revision in `RevisionMissing`. For every local image, all three steps are required:

1. Build it as `dev.local/<service>:<tag>`.
2. Load it with `minikube image load dev.local/<service>:<tag>`.
3. Set `imagePullPolicy: Never` in the Knative Service.

Build and load images before applying the Knative Service manifests.

### Required resources

The repository must contain resources equivalent to:

```text
k8s/
  garage.yaml
  redis.yaml
knative/
  broker.yaml
  measurement-api.yaml
  storage-function.yaml
  analytics-function.yaml
  report-function.yaml
  triggers.yaml
scripts/
  install-knative.sh
  build-and-load.sh
  measurement_simulator.py
```

Suggested apply order:

```bash
minikube start --driver=docker --cpus=4 --memory=6g
bash scripts/install-knative.sh
kubectl apply -f k8s/
kubectl apply -f knative/broker.yaml
bash scripts/build-and-load.sh
kubectl apply -f knative/measurement-api.yaml
kubectl apply -f knative/storage-function.yaml
kubectl apply -f knative/analytics-function.yaml
kubectl apply -f knative/report-function.yaml
kubectl apply -f knative/triggers.yaml
kubectl get ksvc,broker,trigger
```

At least two event-driven functions must set:

```yaml
spec:
  template:
    metadata:
      annotations:
        autoscaling.knative.dev/min-scale: "0"
```

### Kourier routing

Kourier routes by hostname. An IP request without the correct `Host` header commonly returns `404` even when the service is healthy.

Obtain the hostname and Kourier port:

```bash
kubectl get ksvc measurement-api
KOURIER_PORT=$(kubectl get svc -n kourier-system kourier \
  -o jsonpath='{.spec.ports[?(@.name=="http2")].nodePort}')
minikube ip
curl http://$(minikube ip):$KOURIER_PORT/health \
  -H "Host: measurement-api.default.example.com"
```

Or use the reliable host-side port-forward:

```bash
kubectl port-forward -n kourier-system svc/kourier 8090:80
curl http://127.0.0.1:8090/health \
  -H "Host: measurement-api.default.example.com"
```

Every request through Kourier must include that Host header. Replace the hostname if `kubectl get ksvc` reports a different URL.

Example submission:

```bash
curl -X POST http://127.0.0.1:8090/measurements \
  -H "Host: measurement-api.default.example.com" \
  -H "Content-Type: application/json" \
  -d '{
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values_ms": [10, 11, 13, 12, 15],
    "timestamp": "2026-06-22T10:00:00Z"
  }'
```

---

## Testing Requirements

Students must provide command output, logs, and short explanations for every test.
The report should document the tests and their results in a traceable, readable form.

### Deployment test

Start the application with your one command on a fresh Minikube cluster (`make up` or your script), then run:

```bash
kubectl get ksvc
kubectl get broker
kubectl get trigger
kubectl get pods
```

Show that all Knative Services are Ready, the Broker and Triggers are Ready, and Garage and Redis are running with persistent storage.

### Workflow tests

Test all three workflows using the request bodies in Section 5. For each workflow, show:

- The initial `202` response.
- Job-state transitions from `queued` to the correct terminal status.
- The raw measurement object where applicable.
- The final report for Workflows B and C.
- JSON and CSV retrieval of the same report.
- A `404` for an unknown measurement in Workflow C.

Every `curl` request through Kourier must include:

```bash
-H "Host: measurement-api.default.example.com"
```

### Eventing trace

Every function must log one line when receiving an event, including CloudEvent `id`, `type`, and `source`.

Trace one Workflow B request through all three functions. Show the emitted and received event types and correlate them with `job_id`; where a function emits a new CloudEvent, log both the incoming and outgoing event IDs.

Useful commands:

```bash
kubectl logs -l serving.knative.dev/service=storage-function
kubectl logs -l serving.knative.dev/service=analytics-function
kubectl logs -l serving.knative.dev/service=report-function
```

### Garage and Redis tests

Show:

- A downloaded raw measurement JSON object.
- A downloaded report JSON object.
- A bucket listing with no CSV report objects.
- `redis-cli KEYS "job:*"` and `redis-cli HGETALL job:<job_id>`.
- `redis-cli KEYS "meas:*"` and one measurement hash.

The job hash must not contain a duplicate analysis result.

Garage has no web console. Buckets created through S3 may have only a key-local alias, so address them by ID when using the Garage CLI:

```bash
kubectl exec deploy/garage -- /garage bucket list
kubectl exec deploy/garage -- /garage bucket info \
  $(kubectl exec deploy/garage -- /garage bucket list | awk '/measurements/{print $1}')
```

### Idempotency test

Deliver the same event twice or repeat report processing and show that:

- The object key is unchanged.
- The derived `report_id` is unchanged.
- Only one raw object and one report object exist for the measurement.
- Job state remains valid.

### Scale-to-zero and cold-start test

After the last request, wait approximately 60 to 90 seconds and show that event-driven function pods have reached zero:

```bash
kubectl get pods
```

Then time the first request and a second warm request:

```bash
time curl http://127.0.0.1:8090/health \
  -H "Host: measurement-api.default.example.com"
time curl http://127.0.0.1:8090/health \
  -H "Host: measurement-api.default.example.com"
```

The health requests demonstrate the API Service's cold and warm response. Also submit Workflow B while watching pods, then poll its job to `completed`; this demonstrates that the Storage, Analytics, and Report Functions scale from zero and finish an end-to-end request.

Also run:

```bash
kubectl get pods -w
```

Provide a short interpretation of the difference between the cold and warm timings. Exact values depend on the machine; evidence around 0.97 seconds cold and 0.005 seconds warm is plausible but is not a required target.

---

(a2-grading)=
## Grading

The exercise is scored out of 100 points in two parts.

| Part | Points |
|---|---|
| Interview | 50p |
| Assignment | 50p |

The deadline comes from the course announcement, not this page.

### Assignment, 50p

The assignment score is the submitted system. The four buckets below add up to its 50 points.

| Bucket | Points |
|---|---|
| Required Components | 20p |
| Required Workflows | 10p |
| Testing Requirements | 15p |
| Knative Environment | 5p |

Required Components covers the four services, the Broker and Triggers with the exact event types and data contracts, Garage, and the Redis state contract. Testing Requirements covers the six test sections above: deployment, workflows A–C, the eventing trace, Garage and Redis, idempotency, and scale-to-zero. Each test is graded on the evidence in the report, not on the claim.

### Interview, 50p

The total 50 points are split between the interview and the report.

| Bucket                             | Share |
|------------------------------------|-------|
| Interview                          | 40p   |
| Report                             | 10p   |

The interview checks that you understand the system you built. You should be able to explain the technologies used, how a request moves through the pipeline, and the decisions in your implementation, such as why a handler has to be idempotent and where each piece of state lives.

Students should understand Knative Serving and Eventing, Brokers and Triggers, CloudEvents, at-least-once delivery and idempotency, scale-to-zero and cold starts, the placement of state in Redis and Garage, private against public services, and the difference between the in-memory channel and the RabbitMQ queues of Assignment 1. Expect questions on any of them.

Students should be able to explain the working system, failing to do so can result in 0 points for the **ENTIRE** assignment.

#### Report

The interview also checks your report. The report documents the system you built. Every point in this assignment that asks you to show, demonstrate, or provide evidence belongs in it.

That covers the command outputs and logs named under Testing Requirements: the Ready state of the Knative Services, the Broker and the Triggers, the three workflow runs with their job transitions, the event trace of one Workflow B request across the three functions, the downloaded objects and the Redis hashes, the idempotency check, and the cold and warm timings after scale-to-zero.

Output should be documented in a traceable and readable way, failing to do so can result in 0 points for the report.

## Deliverables

Everything goes into one repository. This is what has to be in it:

1. The source of the four services, each with its own Dockerfile: Measurement API, Storage Function, Analytics Function, Report Function.
2. `k8s/garage.yaml` and `k8s/redis.yaml`, both with persistent volumes.
3. `knative/broker.yaml`, one Knative Service manifest per service with a `dev.local` image and `imagePullPolicy: Never`, and `knative/triggers.yaml` with the exact event types.
4. `scripts/install-knative.sh` with the pinned versions and the retry on the configuration patches.
5. `scripts/build-and-load.sh`, `scripts/measurement_simulator.py`, and `scripts/simulator.yaml` from the template.
6. One command that brings the whole application up on a fresh Minikube cluster: Knative install, image build and load, and the manifests in the right order. A `Makefile` target or a script is enough, for example `make up`.
7. `requirements.txt` with `cloudevents>=1.10,<2` in every function.
8. A `README.md` with the start command, the apply order behind it, and how to run every test.
9. The configuration the backing services need, with local test values and no real secrets.
10. The report, with the outputs, logs and screenshots for each of the six test sections.

The submission keeps the structure of the {ref}`starting template <a2-starting-template>`:

```{raw} html
<a class="download-card" href="_static/knative-pipeline-template.zip" download>
  <span>
    <span class="download-card-title">Starting template (ZIP, 41&nbsp;KB)</span>
    <span class="download-card-meta">Function skeletons, ping simulator, Bruno collection, install scripts, empty Knative and Kubernetes files</span>
  </span>
</a>
```

Before you hand in, clone your repository into an empty folder and follow your own README. If it does not work from there, it does not work for us either.
