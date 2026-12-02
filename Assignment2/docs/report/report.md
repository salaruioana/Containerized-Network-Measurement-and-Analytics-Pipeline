# Serverless Network Measurement Pipeline on Knative

**AIC 2026 · Assignment 2 · Group 05 · Report**

| Member | Responsibility |
|---|---|
| Yaron Rüger | Measurement API |
| Sebastian Hietsch | Storage Function |
| Attila Léhárt | Analytics Function |
| Ioana Salaru | Report Function, Error Logger Function |
| Oliver Klager | Platform: Minikube, Knative, Garage, Redis, Broker and Triggers, integration |

Every claim in this report is backed by evidence from our cluster. Each evidence item shows the command as it was run, its output, and a short explanation of what it proves. Excerpts are shortened (…), never edited. The files under `evidence/` of our repository hold the full outputs.

<!-- Each include line below pulls in an owner's file when the report is built.
     The headings in this file own the numbering. See README.md next to it. -->

## 1 Architecture

The system receives network measurements over HTTP and processes them in a pipeline of five
Knative Services connected only by CloudEvents (Fig. 1). The **measurement API** is the only
public service. It validates a request, creates the job, emits the first event and answers `202`;
it also serves every read. The **storage**, **analytics** and **report functions** are
cluster-local: Kourier does not route to them, and only the Broker reaches them, through one Trigger
each. No function calls another. Every handoff is an event to the Broker `default`, which delivers
it to the Trigger whose filter matches its `type`. The optional **error logger** consumes
`measurement.failed` and only logs it.

![Architecture](img/architecture.svg)

**Fig. 1 – Architecture.** Solid arrows: CloudEvents, labelled with their `type`; grey arrows: the
events a function emits back to the Broker. Dashed green lines: state access. The error logger
(dashed outline) keeps no state. All five services scale to zero when idle.

Because every service keeps its state in Redis or Garage and nothing in memory between two
requests, Knative can stop all of them when they are idle and start them again on the next event.
Because the functions only meet at the Broker, a function knows nothing about who produced an
event or who consumes its own, and the order of the pipeline lives in the Triggers alone.

The three workflows are three paths through one job state machine. Every `POST` answers `202` with
the job in `queued`, and the client polls `GET /jobs/{job_id}`:

| Workflow | Request | Events | Job status |
|---|---|---|---|
| A: store | `POST /measurements` | `measurement.created` | `queued → completed` |
| B: store and analyze | `POST /measurements/analyze` | `measurement.created`, `measurement.analysis.requested`, `analysis.completed` | `queued → stored → analyzed → completed` |
| C: analyze a stored measurement | `POST /measurements/{id}/analyze` | `measurement.analysis.requested`, `analysis.completed` | `queued → analyzed → completed` |

**Table 1 – Workflows.** In Workflow C the API emits `measurement.analysis.requested` itself, with
the `object_key` from the stored metadata. Each stage has its own failure status
(`failed_measurement_storage`, `failed_analysis`, `failed_report_storage`), so a job that stops
says where.

## 2 Components

### 2.1 Measurement API

<!-- include: ../measurement-api-report-section.md -->

### 2.2 Storage Function

<!-- include: ../storage-function-section.md -->

### 2.3 Analytics Function

<!-- include: ../analytics-function-section.md -->

### 2.4 Report Function

<!-- include: ../report-function-section.md -->

### 2.5 Error Logger Function

<!-- include: ../error-logger-function-section.md -->

### 2.6 Platform and Deployment

<!-- include: ../deployment-section.md -->

## 3 State, Delivery and Idempotency

**Where state lives.** No service keeps anything in memory between two requests. Every piece of
state has exactly one writer, or one writer per field:

| State | Where | Written by | Read by |
|---|---|---|---|
| Job `job:{job_id}`: `measurement_id`, `status`, `report_id` | Redis hash | API creates it (and deletes it if the emit fails); storage, analytics and report set the status of their stage; report sets `report_id` | API |
| Measurement metadata `meas:{measurement_id}` | Redis hash | storage | API |
| Raw measurement, immutable | bucket `measurements`, key `{source}-{target}/{m-id}.json` | storage | analytics |
| Report with the result embedded | bucket `reports`, key `{r-id}.json` | report | API |
| CSV representation | nowhere: the API renders it on each request | – | – |

**Table 2 – State.** The analysis result exists once, inside its report. The job holds only the
`report_id`, and `GET /jobs/{job_id}` joins the result in from the report. The report id is
derived from the measurement id (`m-a1b2` → `r-a1b2`), so a measurement has exactly one report.

**Guarded status changes.** All status changes go through Lua scripts in `aic_common/state.py`.
Inside Redis, they check that the job exists and that its current status is an allowed predecessor,
and they set the new status in the same step. An update never creates a partial job for an unknown
id; setting the current status again is a no-op; a step backwards is rejected.

| New status | Allowed from |
|---|---|
| `stored` | `queued` |
| `analyzed` | `queued` (C), `stored` (B) |
| `completed` | `queued` (A, storage); `analyzed` or `failed_report_storage` (B, C, report, together with `report_id`) |
| `failed_measurement_storage` | `queued` |
| `failed_analysis` | `queued`, `stored` |
| `failed_report_storage` | `analyzed` |

**Table 3 – Status transitions.**

**At-least-once delivery.** The Broker delivers an event to a function as an HTTP `POST`. A function
answers 2xx only after its durable write has succeeded and its outgoing event was accepted by the
Broker. Any other answer makes the Broker redeliver: 5 retries with exponential backoff after 0.5,
1, 2, 4 and 8 s. A function therefore answers with an error only when a retry can help:

| Outcome | Storage | Analytics | Report |
|---|---|---|---|
| Success | `204` | `204` | `204` |
| Malformed event | `204`, logged | `204`, logged | `204`, logged |
| Unknown job, or a status that has already moved on (stale or repeated event) | `204` | `204` | `204` |
| Work that cannot succeed (invalid data, missing raw object, unknown metric) | `failed_measurement_storage`, `204` | `failed_analysis`, `204` | `204` |
| Redis, Garage or the Broker unreachable | `503`, status unchanged | `503`, status unchanged | `failed_report_storage`, `500` |

**Table 4 – Answers to the Broker.** A failure that a retry cannot fix is acknowledged, so a broken
event cannot loop. Storage and analytics also emit `measurement.failed` with the stage and the
error, which the error logger records.

**Idempotency.** At-least-once means a function can see the same event twice, and the
InMemoryChannel does not keep the order of events. Every handler gives the same result for a
repeated event:

- *Storage* writes the raw object only if it does not exist yet, and never changes it. A
  redelivery after a failed emit finds the job in `stored` and emits again without writing again.
- *Analytics* persists nothing but the status. A repeated event recomputes the same result.
- *Report* writes to the key derived from the measurement, so a repeated event or a new analysis
  of the same measurement overwrites the one report instead of adding a second.
- The status guard turns a repeated status change into a no-op and rejects a backwards one.

**InMemoryChannel against RabbitMQ.** Assignment 1 had durable RabbitMQ queues on a volume,
persistent messages, publisher confirms and manual acknowledgements. A message survived a broker
restart and waited in its queue until a consumer took it. The InMemoryChannel holds an event only
in the memory of its dispatcher and pushes it to the subscriber. If the dispatcher restarts, or
the 5 retries run out, the event is gone, and its job stays at its last status. Delivery is also
synchronous: the channel answers the Broker only after the subscriber has answered. Because a
subscriber answers only after its own emit, one emit waits for the whole rest of the chain.
§2.6 describes how this made the first Workflow B after scale-to-zero fail, and how a longer emit
timeout fixed it.

## 4 Tests and Evidence

### 4.1 Automated Tests

Three automated suites run with one command each (`make test` runs all three). All passed on the
cluster on Nov 28, 2026 right after `make up`, and again on Dec 1, 2026, started with every
service scaled to zero.

| Suite | What it covers | Result |
|---|---|---|
| Unit tests (`services/tests/`), no cluster: `fakeredis` with the Lua scripts, `moto` for S3, a stub Broker | Analytics rules (51), measurement API (30), report (21), state module (20), events module (19), storage module (12), storage function (11), analytics function (10), error logger (4) | 178 passed |
| Black-box suite (`tests/`), HTTP through Kourier only | The template's 6 public tests, plus 25 of ours: Workflows B and C with the assignment's numbers, the report as JSON and CSV, a second analysis of one measurement, Workflow A with analysis fields, `400` and `404` cases with no job created, and a `measurement.failed` event posted to the Broker ingress that must appear in the error logger's log | 31 passed |
| Bruno collection (`bruno/`), via the CLI | 11 requests, one per endpoint and error case, each with its status assertion | 11 passed, 12 of 12 assertions |

**Table 5 – Automated tests.** The `503` path, where the Broker rejects an event, cannot be provoked
from outside the cluster; the unit tests of the API cover it, including the job rollback.

### 4.2 Deployment

<!-- include: ../../evidence/deployment.md -->

### 4.3 Workflows A–C

<!-- include: ../../evidence/workflows.md -->

<!-- include: ../../evidence/raw-object-evidence.md part=1 -->

### 4.4 Eventing Trace

<!-- include: ../../evidence/eventing-trace.md -->

### 4.5 Garage and Redis

<!-- include: ../../evidence/garage-and-redis.md -->

### 4.6 Idempotency

<!-- include: ../../evidence/idempotency.md -->

<!-- include: ../../evidence/raw-object-evidence.md part=2 -->

### 4.7 Scale-to-Zero and Cold Start

<!-- include: ../../evidence/scale-to-zero.md -->

## 5 Limitations and Lessons

- **Events can be lost.** The InMemoryChannel keeps events only in memory. An event in flight is
  lost if its dispatcher restarts, or once the 5 retries (15.5 s of backoff in total) have run out,
  for example while Garage is down for longer. The Broker has no dead-letter sink, and nothing
  restarts a job, so the job stays at its last status. With a durable channel such as Kafka, or a
  dead-letter sink plus a job that re-emits stuck work, this would not happen.
- **A cold Workflow B is slow.** Delivery is synchronous, so the first Workflow B after
  scale-to-zero waits for the cold starts of the API, storage, analytics and report in a row:
  about 9 s until the `202`, against 75 ms when warm. That is within the 30 s emit timeout, but
  close to a client that gives up after 10 s. `min-scale: "1"` for the API alone would shorten it,
  at the cost of one pod that never scales to zero. We kept all services at zero, so the
  scale-to-zero test shows the full behaviour.
- **Orphans after a lost answer.** If the API's emit times out or its connection breaks after the
  channel has already delivered the event, the API still deletes the job and answers `503`. If storage
  read the job before the rollback, it keeps a raw object and a `meas:` hash without a job, and
  analytics and report drop the events of that job, because it no longer exists. We saw this once with the original 5 s timeout
  (§2.6). With 30 s it needs a much slower chain, but it is still possible.
- **Single instances.** Redis and Garage each run as one pod (`replication_factor = 1` in Garage),
  on volumes of a single Minikube node. `Recreate` gives a short downtime on every update. Their
  data survives a pod restart (§4.2), but not the loss of the node.
- **Lesson: test from cold.** The cold-start failure stayed hidden through every warm test run.
  It appeared only when evidence was collected after the services had scaled to zero. A test
  that starts from zero belongs in every serverless test plan, not only in the scale-to-zero
  section.

## 6 Use of AI

We used AI assistants as a support tool. The design decisions, the code and the evidence are our
own responsibility: every suggestion was reviewed and tested before it was merged, every output
in `evidence/` comes from our own runs on our cluster, and every member can explain the system.

- **Platform and integration (Oliver, Claude Code):** the work plan from the division of work and
  the GitLab issues; the report skeleton and its build script; the diagnosis of the cold-start failure
  from the logs of the API, storage and the Broker ingress, and the timeout fix; drafts of the
  README, of sections of the report, which were checked against the manifests, the code and the measured outputs.
- **Storage function (Sebastian, Gemini/Antigravity):** I used AI to help me gain an overview of the project and manage my backlog on GitLab. I also used it to create suggestions for my implementations which I then reviewed and adapted as needed.
- **Report Function and Error Logger Function (Ioana Salaru, ChatGPT):** AI assistance was used to discuss implementation details, debug issues, design and refine unit and integration tests, and prepare the documentation. All suggested changes were reviewed, implemented, and tested by the author.
- **Analytics Function and events module (Attila Léhárt, Claude Code):** I used AI to help refine the code and tests of qos.py, the analytics handler and events.py, and reviewed and tested every change myself. It drafted the Analytics section of the report, which I checked against qos.py, the handler and state.py. It drafted evidence/eventing-trace.md and evidence/scale-to-zero.md. I ran the commands on our cluster myself and put my outputs into them.
- **Measurement API (Yaron Rüger, Claude Code):** a read-only check of the template and the shared helpers before coding; drafts of the request models, the error handlers, the three POST workflows with the job rollback, the GET endpoints with the report join and CSV, the Knative manifest and the unit tests, which I reviewed, changed where I disagreed and verified by breaking the code on purpose until a test failed; drafts of `docs/api-convention.md`.