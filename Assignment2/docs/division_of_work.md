# Assignment 2 – Division of Work

Nov 9, 2026 · @oli

## Overview

The same five people keep the same five areas as in Assignment 1, but each package has been rebalanced for Knative. Docker Compose is gone, so infrastructure shifts to Garage on Kubernetes, the Broker and Triggers, and the one-command setup. In return, every service owner now adds their Dockerfile and `requirements.txt`, writes their Knative Service manifest, owns at least one shared convention, and leads at least one of the six required test sections.

| Area | Assignment 1 | Assignment 2 |
| --- | --- | --- |
| Event transport | Durable RabbitMQ queues | CloudEvents through a Knative Broker and Triggers on InMemoryChannel (not durable, no ordering) |
| Workers | Long-running containers | Knative Services; at least two functions scale to zero |
| Deployment | Docker Compose plus Kubernetes | Minikube with Knative Serving v1.22.1, Eventing v1.22.2, Kourier v1.22.1 |
| Images | Built by Compose | One `Dockerfile` and one `requirements.txt` per service in `services/<service>/`, built and loaded as `dev.local/<service>:dev` by `scripts/build-and-load.sh`, `imagePullPolicy: Never` |
| Setup | `docker compose up --build` | One command on a fresh cluster, e.g. `make up`; the template has no `Makefile` yet |
| Grading | System-focused | 50p system, 40p interview, 10p report; anyone unable to explain the system can cost the whole team the assignment |

Read `CONTRACT.md` from the template first. Endpoints, event types, job statuses and analytics results are fixed there and checked by the grading tests.

## What the template already provides

The template already includes the finished install and build scripts, fixes every contract name and environment variable, and ships the analytics spec as a red test suite. Nobody rebuilds these. The packages below cover only what is still empty.

| Path | State in the template | Who works on it |
| --- | --- | --- |
| `CONTRACT.md`, `services/aic_common/contract.py` | Fixed: event types and sources, buckets, job statuses, ID and Redis key prefixes, the `AnalyticsResult` model | Nobody edits; everyone imports the names |
| `.env.example` | Every env var name with demo values, e.g. `S3_REGION=garage`, `BROKER_URL` | Oliver turns it into a ConfigMap and Secret |
| `scripts/install-knative.sh` | Done: pinned versions, apply order, 12 × 5 s retry, `example.com` domain | Oliver runs and verifies |
| `scripts/build-and-load.sh` | Done: builds and loads all four `dev.local/<service>:dev` images | Builds `services/<service>/Dockerfile` with `services/` as context; works once all four Dockerfiles exist |
| `services/<service>/Dockerfile` | Done for `measurement_api`; the template's shared file was split | Each function owner copies it for their service |
| `services/<service>/requirements.txt` | Done for `measurement_api`, with `cloudevents>=1.10,<2` pinned | Each function owner adds theirs, plus a line in `requirements-dev.txt` |
| `services/*/main.py` | `GET /health` everywhere; each function has a `POST /` handler that raises | Each service owner |
| `services/analytics_function/qos.py`, `services/tests/test_qos.py` | All signatures and constants, plus a red test suite as the spec | Attila |
| `tests/` | Black-box API suite covering health and Workflow A only; grading runs more | Oliver extends it |
| `bruno/` | 11 requests with status assertions, two environments | Yaron keeps it green |
| `scripts/measurement_simulator.py`, `scripts/simulator.yaml` | Done | Sebastian checks it against the cluster |
| `knative/*.yaml`, `k8s/*.yaml` | Empty, with a header saying what belongs there | See each package |
| `Makefile` | Missing | Oliver |

Shared code goes in `services/aic_common/`, because every Dockerfile copies it into its image.

Deliverables 1 and 7 ask for a Dockerfile and a `requirements.txt` per service, while the template ships one of each. The deliverables take priority, so every service has its own pair in `services/<service>/`.

## Agree first: shared conventions

The template fixes the names, the env vars, the service names and the image tag. Still open are the shared modules in `aic_common` and the data formats that pass between services. Each item below has a proposer who drafts it in the first days, and the whole team agrees on it before the services are wired together.

| Convention | Proposer | What it settles |
| --- | --- | --- |
| Events module `aic_common/events.py` | Attila | Pydantic models for the four event bodies; `parse()` around `cloudevents.http.from_http`; `emit()` that POSTs a binary-mode CloudEvent to `BROKER_URL` with `httpx` and raises on non-2xx; types and sources taken only from `EventTypes` and `EventSources` |
| Delivery and logging | Attila | 2xx only after the durable write and the outgoing event are accepted; non-2xx only when a retry can help; malformed events logged and acknowledged; one receive line with `id`, `type`, `source`, `job_id`; incoming and outgoing IDs; level from `LOG_LEVEL` |
| Analytics scope | Attila | Which metrics to ship; proposal: every class in `test_qos.py`, including throughput and the jitter metric |
| Storage module `aic_common/storage.py` | Sebastian | `boto3` client from `S3_ENDPOINT`, `S3_REGION` and the keys, with path-style addressing; bucket names from `Buckets`; `object_key` `h1-h2/m-001.json` versus `object_path` `measurements/{object_key}`; an S3 test double in `requirements-dev.txt` |
| Raw measurement format | Sebastian | The JSON in the `measurements` bucket, which `CONTRACT.md` leaves to the team: samples, unit, timestamp, optional packet counts. Attila signs off, since Analytics reads it |
| State module `aic_common/state.py` | Ioana | `job:` and `meas:` hashes using the prefixes from `contract.py`; a guarded update that never creates a partial job; no result in Redis; `fakeredis` in `requirements-dev.txt` |
| Requests and IDs | Yaron | Validation rules, `values` as an alias for `values_ms`, arrival time when `timestamp` is missing, field names for optional packet counts (proposal: `packets_sent`, `packets_received`), default `threshold_ms` of 30, ID formats `m-…`, `job-…`, `r-…`, `{"error": "..."}` bodies |
| Platform | Oliver | ConfigMap and Secret names, a Knative Service skeleton every owner copies (cluster-local label, `min-scale`, env from ConfigMap and Secret, `imagePullPolicy: Never`), Makefile targets |

After agreement, a change to any convention goes through a pull request reviewed by every owner it affects.

## Person 1 – Measurement API Service (Yaron)

**Main responsibility:** the only public service: validation, job creation, event emission and every read.

### Implementation

- Add the six contract endpoints to `services/measurement_api/main.py`; `GET /health` is already there:
  - `POST /measurements`
  - `POST /measurements/analyze`
  - `POST /measurements/{measurement_id}/analyze`
  - `GET /jobs/{job_id}`
  - `GET /measurements/{measurement_id}`
  - `GET /reports/{report_id}`
- Validate: `source_host`, `target_host`, `metric` and at least one sample are required, and Workflow B also requires `analysis`. Accept `values` as an alias for `values_ms`, accept an optional `unit`, and use the arrival time when `timestamp` is missing.
- Answer `400` with `{"error": "..."}` and create no job; the Bruno `Missing Field` and `No Samples` requests check this.
- Mint IDs with the prefixes from `contract.py` and write the `queued` job before emitting.
- Emit `measurement.created`: `analyze_after: false` for Workflow A; `true` plus `analysis` and the effective `threshold_ms` for Workflow B.
- Workflow C: look up `meas:{measurement_id}`, return `404` before creating a job, and emit `measurement.analysis.requested` with the stored timestamp and `object_key`.
- If the Broker rejects an event, delete the new job and return `503`.
- `GET /jobs/{job_id}`: omit null fields, so a Workflow A job has no `report_id` (the public suite asserts this). Once `report_id` exists, read the report from Garage and join its `result`; never copy it into Redis.
- `GET /measurements/{measurement_id}`: metadata only, with `object_path` containing the measurement ID.
- `GET /reports/{report_id}`: JSON by default. `?format=csv` returns `Content-Type: text/csv` with one header row and one data row, one column per `result` field, rendered on read and never stored.
- Keep `services/measurement_api/Dockerfile` and its `requirements.txt` working, and write `knative/measurement-api.yaml` from the shared skeleton: public, Redis, S3 and `BROKER_URL` from the environment, and no `min-scale` floor, so the cold-start test has something to show.
- Keep the Bruno collection green: `npx @usebruno/cli run --env "Port-forward"`.

### Tests and deliverables

- Unit tests in `services/tests/` with FastAPI's `TestClient`, fakeredis and a stubbed `emit()`: `202` on all three workflows, `400` with no job created, `404` for unknown job, measurement and report, and `503` with job rollback.
- Unit tests for the job and report join, null-field omission, and JSON versus CSV output.
- The template's public suite in `tests/` passes against the cluster.
- **Leads test section: Workflows A–C.** Initial `202` responses, job transitions polled to the terminal status, JSON and CSV of the same report, and the Workflow C `404`. Sebastian and Ioana supply the object downloads for this section.
- README part: how to reach the API through Kourier (port-forward and `Host` header) and how to run Bruno.

### Dependencies

Needs the events module (Attila), the state module (Ioana) and the storage module (Sebastian) for report reads. Validation, CSV rendering and all endpoints can be built first: the API already runs on its own with `uvicorn measurement_api.main:app`.

## Person 2 – Storage Function (Sebastian)

**Main responsibility:** raw measurement persistence, measurement metadata and the first job transition.

### Implementation

- Implement the `POST /` handler in `services/storage_function/main.py`, which receives `measurement.created` from the Storage Trigger.
- Parse with the events module; log a malformed event with its metadata and acknowledge it without retrying.
- Store the normalized raw measurement, in the agreed format, in the `measurements` bucket under a deterministic key such as `h1-h2/m-001.json`.
- Treat raw objects as immutable: a redelivered event must not create a second object or change the first.
- Write `meas:{measurement_id}` with all seven fields; Storage is the only writer of measurement metadata.
- `analyze_after: false`: mark the job `completed` and emit nothing.
- `analyze_after: true`: mark the job `stored` and emit `measurement.analysis.requested` with `object_key`.
- On redelivery, still emit the follow-up event if the first attempt failed before the Broker accepted it.
- On failure, set `failed_measurement_storage`, log the `job_id`, and optionally emit `measurement.failed`; return non-2xx on transient errors so Knative retries.
- Log the receive line and both incoming and outgoing event IDs.
- Add `services/storage_function/Dockerfile` and `requirements.txt`, copied from `measurement_api` (serve `storage_function.main:app` on `$PORT`), and a line in `requirements-dev.txt`.
- Write `knative/storage-function.yaml` from the shared skeleton: cluster-local, `min-scale: "0"`.
- **Shared duty:** the storage module `aic_common/storage.py` that the API, Analytics and Report reuse, and the raw measurement format.
- **Shared duty:** run `scripts/measurement_simulator.py` against the cluster with `analyze: false` and `analyze: true` in `simulator.yaml`.

### Tests and deliverables

- Unit tests in `services/tests/` with an S3 test double and fakeredis: store-only, store-and-analyze, metadata fields, duplicate event, failed write, malformed event.
- **Leads test section: Garage and Redis.** A downloaded raw measurement, a bucket listing with no CSV objects (`kubectl exec deploy/garage -- /garage bucket list`), `KEYS "meas:*"` with one hash, and `KEYS "job:*"` with `HGETALL` showing no duplicated result. Ioana supplies the report download.
- Supplies the raw-object part of the idempotency test.

### Dependencies

Needs the `measurement.created` model from the events module (Attila), the request fields (Yaron), the state module (Ioana) and a running Garage (Oliver). The handler logic and its tests can be finished before the cluster exists.

## Person 3 – Analytics Function (Attila)

**Main responsibility:** the analytics calculations, the analysis consumer and the team's eventing conventions.

`qos.py` already has every signature and constant, and `test_qos.py` gives every expected number, so the calculations can start today with `cd services && pytest`. That is why this package also carries two test sections and the events module.

### Implementation

- Implement `round_half_up`, `average`, `jitter`, `packet_loss_percent`, `resolve_metric`, `classify` and `analyze` in `services/analytics_function/qos.py` until `services/tests/test_qos.py` is green.
- Follow the rules in `CONTRACT.md` §4: round half away from zero (not Python's `round()`), flag an anomaly when the maximum exceeds `threshold_ms` (default 30) or loss exceeds 5%, and allow `nominal` only at or below 60% of the threshold with zero or unknown loss.
- Packet loss: compute it only when both counts are present; more received than sent counts as 0.0.
- Ship the throughput and jitter metrics in `TestMetricMapping` too, unless the team cuts them in the analytics scope decision; in that case delete the class.
- Implement the `POST /` handler in `services/analytics_function/main.py` for `measurement.analysis.requested` from both producers, Storage (Workflow B) and the API (Workflow C).
- Read the raw measurement from Garage by `object_key`, call `qos.analyze`, mark the job `analyzed`, and emit `analysis.completed` with `result.model_dump(exclude_none=True)`.
- Persist nothing: no report and no separate analysis object.
- On failure, set `failed_analysis`, log the `job_id`, and optionally emit `measurement.failed`.
- Add `services/analytics_function/Dockerfile` and `requirements.txt`, copied from `measurement_api`, plus a line in `requirements-dev.txt`, and write `knative/analytics-function.yaml` from the shared skeleton: cluster-local, `min-scale: "0"`.
- **Shared duty:** the events module `aic_common/events.py` and the delivery rules, and a check that all three functions log the receive line the same way.

### Tests and deliverables

- `test_qos.py` green.
- Extra tests for what the template does not cover: loss of exactly 5% (no anomaly), `packets_sent: 0`, a Workflow C threshold override, and `resolve_metric` falling back to `metric` when `analysis` is missing.
- Consumer test with a representative event and the captured outgoing event.
- **Leads test section: Eventing trace.** Follow one Workflow B job through all three functions with `kubectl logs -l serving.knative.dev/service=<function>`, correlated by `job_id` with incoming and outgoing event IDs.
- **Leads test section: Scale-to-zero and cold start.** Function pods at zero after 60–90 s, cold versus warm `/health` timings, a Workflow B run from zero under `kubectl get pods -w`, and a short interpretation.

### Dependencies

The consumer needs the raw measurement format and the storage module (Sebastian) and the state module (Ioana). `qos.py` and its tests depend on nobody.

## Person 4 – Report Function (Ioana)

**Main responsibility:** report creation, report persistence, final job completion, and editing the submitted report.

The Report Function is the smallest service, so this package adds the Redis helper, the idempotency tooling and the report editor role. The report alone is worth 10p and can score 0 if it is not traceable and readable.

### Implementation

- Implement the `POST /` handler in `services/report_function/main.py` for `analysis.completed`, and validate the event data.
- Derive `report_id` from `measurement_id` with the prefixes from `contract.py`: `m-a1b2` becomes `r-a1b2`.
- Build the report with `report_id`, `job_id`, `measurement_id`, `measurement_timestamp`, `generated_at` and the embedded `result`.
- Write it to the `reports` bucket as `{report_id}.json`; redelivery and re-analysis overwrite the same object and record the latest `job_id`.
- Attach `report_id` to the job and mark it `completed` through the guarded update.
- On failure, set `failed_report_storage`, log the `job_id`, and optionally emit `measurement.failed`; return non-2xx on transient errors.
- Log the receive line with the CloudEvent `id`, `type` and `source`.
- Add `services/report_function/Dockerfile` and `requirements.txt`, copied from `measurement_api`, plus a line in `requirements-dev.txt`, and write `knative/report-function.yaml` from the shared skeleton: cluster-local, `min-scale: "0"`, so all three functions show up at zero in the scale-to-zero test.
- **Shared duty:** the state module `aic_common/state.py` with the guarded job update that the other services reuse.
- **Shared duty:** a replay script that sends the same CloudEvent, with the same `id`, to the broker twice. It goes through `kubectl port-forward -n knative-eventing svc/broker-ingress`, because `BROKER_URL` only resolves inside the cluster.

### Tests and deliverables

- Unit tests in `services/tests/` with an S3 test double and fakeredis: ID derivation, report structure, successful write, job update, duplicate event, re-analysis with a new `job_id`, failed write, unknown job not created.
- **Leads test section: Idempotency.** Replay one event twice and show an unchanged object key and `report_id`, one raw object and one report for the measurement, and a valid job state. Sebastian supplies the raw-object part.
- Supplies the report download and the CSV-free listing for the Garage section.
- **Report editor.** Set up the report skeleton with the six test sections in week one, fix one evidence format (command, output, short explanation), and assemble the final version.

### Dependencies

Needs the `analysis.completed` model from the events module (Attila) and the storage module (Sebastian). ID derivation, report building and the state module can be tested with no cluster.

## Person 5 – Platform and Integration Lead (Oliver)

**Main responsibility:** the cluster, Knative, the backing services, the Broker and Triggers, the one-command setup, end-to-end integration and the black-box test suite.

### Implementation

- Minikube with the Docker driver, at least 4 CPUs and 6 GB RAM.
- Run `scripts/install-knative.sh` and `scripts/build-and-load.sh` on a fresh cluster. Both are already complete, so change them only if they fail.
- `k8s/garage.yaml`: PVC, a Deployment named `garage` on `dxflrs/garage:v2.3.0`, a ConfigMap with `garage.toml` (`s3_region` equal to `S3_REGION`, the 32-byte hex `rpc_secret`), and a Service `garage` on port 3900. Bootstrap with `--single-node --default-access-key` so the key matches `S3_ACCESS_KEY` and `S3_SECRET_KEY`, and create `measurements` and `reports` (Garage CLI in a Job, or S3 `create_bucket`; decide with Sebastian). This is the riskiest single task in the project, so start it first.
- `k8s/redis.yaml`: PVC, a Deployment with `--appendonly yes`, and a Service `redis` on port 6379.
- Keep every hostname and port identical to `.env.example`. The graded cluster injects other values, so nothing may be hardcoded.
- `knative/broker.yaml`: `MTChannelBasedBroker`, `retry: 5`, exponential backoff, `PT0.5S`.
- `knative/triggers.yaml`: three Triggers with the type strings from `EventTypes`; each consumer reviews its own filter.
- A ConfigMap and Secret built from `.env.example` with its demo values, and the Knative Service skeleton the four owners copy.
- `Makefile`: `up` (install, `k8s/`, wait for Garage and Redis, Broker, build and load, the four services, Triggers, then `kubectl get ksvc,broker,trigger`), `test` (unit tests, public suite, Bruno CLI) and `down`.
- Extend the black-box suite in `tests/` with Workflows B and C, the expected numbers (17.4 ms for B, 12.2 ms for C), the CSV shape, the `400` and `404` cases with no job created, and the `503` path where possible. Grading runs more tests against the same contract, so this is our early warning.
- `README.md`: start command, apply order, and how to run every test, using the commands each section lead provides.

### Tests and deliverables

- **Leads test section: Deployment.** `make up` on a fresh cluster, then `kubectl get ksvc`, `broker`, `trigger` and `pods`, all Ready, with bound volumes for Garage and Redis.
- Persistence check: delete the Redis and Garage pods and show the data survives.
- `make test` green on the cluster before each integration session and before submission.
- Fresh-clone rehearsal before submission: clone into an empty folder and follow the README on a new Minikube cluster.
- Run the integration sessions where the team wires the services together.

### Dependencies and workload boundaries

Needs each owner's Dockerfile, `requirements.txt` and Knative Service manifest. Garage, Redis, the Broker and the Triggers can start today, because the install script is done. Oliver does not debug or repair the other four services; each owner fixes defects in their own code, and the team helps if the platform takes longer than planned.

## Workload balance

Each person carries one build area, one shared duty and at least one graded test section. Where a service is smaller, its owner takes more test evidence or tooling.

| Person | Builds | Manifests and scripts | Shared duty | Test sections led | Report |
| --- | --- | --- | --- | --- | --- |
| Yaron | Measurement API: 6 endpoints, validation, rollback, CSV, job join | `measurement-api.yaml` (Dockerfile and `requirements.txt` exist) | Requests and IDs; Bruno collection green | Workflows A–C | API section, Kourier usage |
| Sebastian | Storage Function | Dockerfile, `requirements.txt`, `storage-function.yaml` | `aic_common/storage.py`, raw measurement format, simulator check | Garage and Redis | Storage section |
| Attila | `qos.py` (full test suite) and the Analytics Function | Dockerfile, `requirements.txt`, `analytics-function.yaml` | `aic_common/events.py`, delivery and logging, analytics scope | Eventing trace; scale-to-zero | Analytics section |
| Ioana | Report Function | Dockerfile, `requirements.txt`, `report-function.yaml`, replay script | `aic_common/state.py` | Idempotency | Report section; report editor |
| Oliver | Platform, no application code | `k8s/`, Broker, Triggers, ConfigMap, Secret, `Makefile` | Platform conventions, extended black-box suite, README | Deployment | Deployment section |

Why it balances:

- **Yaron** has the largest codebase, so he leads one test section and takes no tooling; the extended black-box tests went to Oliver.
- **Attila**'s calculations arrive with signatures and a full test suite, so he takes two test sections and the events module.
- **Ioana** has the smallest service, so she takes the replay tooling and the report editor role.
- **Oliver** no longer writes the install and build scripts, which ship finished, so he takes the extended black-box suite and `make test`. Garage bootstrap is still the biggest integration risk.

Review this split at the midpoint. If one package is clearly running over, move a test section or a shared duty rather than leaving one person blocked.

## Shared work, interview and fairness

The interview is worth 40p and checks that everyone understands the whole system, not just their own package. Everyone must be able to explain it, because one person who cannot can cost the team the entire assignment.

### Rules for everyone

- Each owner implements, tests and containerizes their own service, writes its Knative manifest, and fixes its defects.
- Nobody edits `CONTRACT.md` or `aic_common/contract.py`. Import the names from there instead of retyping strings, because a mistyped event type still gets `202` and is routed nowhere.
- Run `cd services && pytest` before every pull request.
- Each owner writes the report section for their own component, in the evidence format Ioana sets.
- Every pull request is reviewed by the next owner along the event flow: Yaron reviews Sebastian, Sebastian reviews Attila, Attila reviews Ioana, Ioana reviews Yaron. Oliver reviews every manifest, Dockerfile and change to `aic_common`.
- Everyone runs `make up` and one full Workflow B on their own machine at least once.
- Everyone helps diagnose cross-service issues; nobody is left blocked on someone else's area.

### Interview preparation

Hold one walkthrough session where each owner explains their part to the others in about 15 minutes. Afterwards, each person should be able to trace a Workflow B request end to end and explain:

- Knative Serving versus Eventing, and Brokers versus Triggers.
- CloudEvents in binary mode, and why type strings must match byte for byte.
- At-least-once delivery, acknowledgement rules, and why every handler is idempotent.
- Scale-to-zero, scale-from-zero and cold starts.
- Where each piece of state lives: Redis for jobs and metadata, Garage for raw measurements and reports.
- Why only the API is public and why functions never call each other.
- InMemoryChannel versus the durable RabbitMQ queues of Assignment 1.

### Shared milestones

- [ ] Eight shared conventions agreed, and the three `aic_common` modules merged
- [ ] Report skeleton set up with the six test sections
- [ ] `test_qos.py` green
- [ ] All four services pass their unit tests locally
- [ ] Garage, Redis, Broker and Triggers Ready on the cluster
- [ ] Workflow A runs end to end; the template's public suite passes
- [ ] Workflows B and C run end to end; the extended suite and Bruno are green
- [ ] Evidence collected for all six test sections
- [ ] Fresh-clone rehearsal passes
- [ ] Walkthrough session held
