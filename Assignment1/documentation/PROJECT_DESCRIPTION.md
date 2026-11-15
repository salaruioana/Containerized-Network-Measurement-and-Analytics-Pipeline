# Project description: Network Measurement and Analytics Pipeline

*Group 05 · AIC 2026 · Assignment 1*

This document explains the system in plain language: what it does, which parts it has, how
those parts talk to each other, and why we built it this way. It ends with how to run it and
how each of us can check, by hand, that our own part works. The exact formats (fields,
messages, keys) are in [`INTERFACES.md`](INTERFACES.md) and [`../CONTRACT.md`](../CONTRACT.md),
a more technical overview is in [`ARCHITECTURE.md`](ARCHITECTURE.md); this document stays one
level above them.

## What the system does

A small client, the ping script, pretends to be a set of network hosts. Each host "pings" its
neighbours and sends the measured latencies to our system. The system does three things with
such a measurement, depending on what the client asks for:

- **store** it (Workflow A),
- **store and analyze** it (Workflow B), or
- **analyze** a measurement that was stored earlier (Workflow C).

Analyzing means turning a list of latency samples into a few quality indicators (average,
minimum, maximum, jitter, packet loss when known), checking them against a threshold, and
labelling the result `nominal`, `degraded` or `critical`. The outcome is saved as a **report**,
which the client can fetch as JSON or as CSV.

The client never waits for this work. It gets a job number back immediately and asks for the
job's status later, the way you would track a parcel.

## The big picture

![Architecture](report/architecture.svg)

There are four of our own services and three off-the-shelf building blocks:

| Part | Kind | In one sentence |
|---|---|---|
| API Gateway | our service | The front door: checks requests, creates jobs, hands work to the queues, answers questions. |
| Storage Service | our service | Saves the raw measurement and its description. |
| QoS Analytics Service | our service | Computes the quality indicators and the verdict. |
| Report Service | our service | Saves the report and marks the job as done. |
| RabbitMQ | message broker | Carries work from one service to the next. |
| Redis | key-value store | Holds the small, frequently changing state: jobs and measurement descriptions. |
| Garage | S3 object store | Holds the durable files: raw measurements and reports. |

The services are lined up like stations on an assembly line. Between two stations there is a
queue in RabbitMQ. A station takes one item from its input queue, does its job, and puts the
next piece of work on its output queue. Only the first station, the gateway, talks to the
outside world over HTTP.

## The components

### API Gateway

The only service you can talk to over HTTP. When a request comes in, it first checks it
(are the hosts there, is there at least one sample, is the threshold sensible). A bad request
is rejected with `400` and nothing else happens. A good one gets a fresh job id (and a fresh
measurement id for A and B). The gateway writes the job into Redis as `queued`, puts a message
on the right queue, and answers `202` with the job id. That is all it does on the way in.

On the way out it answers questions: what is the status of this job, what do we know about
this measurement, show me this report. For that it reads Redis and the reports bucket. If a
job is finished, the gateway fetches its report and shows the result together with the job.
CSV is produced on the fly from the stored JSON report; no CSV file is ever stored.

The gateway never writes a measurement, an analysis or a report itself. Those belong to the
other three services.

### Storage Service

Listens on `measurement.created`. For every message it writes the raw measurement as a JSON
file into the `measurements` bucket, then writes a short description of it (hosts, metric,
time, where the file is) into Redis. It is the only service that writes these descriptions.

Then it looks at whether analysis was requested. If not (Workflow A), the job is finished and
it marks it `completed`. If yes (Workflow B), it marks the job `stored` and puts an analysis
request on `measurement.analysis.requested`.

If saving fails, for example because Garage is down, it marks the job
`failed_measurement_storage` and also drops a note on the optional error queue
`measurement.failed`. Nothing reads that queue; it is there so failures are visible in
RabbitMQ.

### QoS Analytics Service

Listens on `measurement.analysis.requested`. That queue gets work from two places: from the
storage service (Workflow B) and directly from the gateway (Workflow C, when the measurement
already exists). Both mean the same thing, so they arrive at the same place.

The service finds the raw file through the measurement description in Redis, reads it from
Garage and runs the calculations in `qos.py`. A batch is `critical` as soon as its single worst
sample is above the threshold (or more than 5% of packets were lost); it is `nominal` if the
average stays at or below 60% of the threshold and nothing was lost; anything in between is
`degraded`. The service marks the job `analyzed` and sends the result on to
`analysis.completed`.

It stores nothing itself. The result only becomes permanent inside the report. If the analysis
cannot be done (missing file, unknown metric), the job becomes `failed_analysis`.

### Report Service

Listens on `analysis.completed`. It builds a report document that contains the analysis result,
saves it to the `reports` bucket, writes the report id into the job and marks the job
`completed`. If saving fails, the job becomes `failed_report_storage`.

The report id is not random: it comes from the measurement id (`m-abc` → `r-abc`). So one
measurement has exactly one report. Analyzing it again overwrites the same report, and the
report remembers which job wrote it last.

### RabbitMQ

The conveyor belt between the services. It has three required queues, each named after the
event that puts work on it, plus the optional error queue:

| Queue | Filled by | Emptied by |
|---|---|---|
| `measurement.created` | gateway | storage |
| `measurement.analysis.requested` | storage (B), gateway (C) | analytics |
| `analysis.completed` | analytics | report |
| `measurement.failed` | storage, on a failed write | nobody |

Queues and messages are durable, so queued work survives a broker restart.

### Redis

The shared notebook. It holds two kinds of entries: one per **job** (which measurement, which
status, and later which report) and one per **measurement** (its description and where its file
is). Every service writes only the fields it is responsible for. Redis writes everything to an
append-only file on a volume, so nothing is lost on a restart.

### Garage

The filing cabinet: an S3-compatible object store with two buckets in use, `measurements` for
raw files and `reports` for reports. A third bucket, `errors`, is created because the
assignment recommends it, but we do not use it. A small one-shot helper, `garage-init`, creates
the buckets when the stack starts. Garage's data also lives on volumes.

## How a request travels

**Workflow B** shows all of it. The ping script sends a measurement to
`POST /measurements/analyze`. The gateway checks it, writes `job-1: queued` into Redis, puts the
measurement on `measurement.created`, and answers `202 queued` straight away. The storage
service picks the message up, saves the file and the description, sets `job-1: stored`, and
puts an analysis request on the next queue. Analytics reads the file, computes the result,
sets `job-1: analyzed` and passes the result on. The report service saves `r-1`, writes the
report id into the job and sets `job-1: completed`. Meanwhile the client has been asking
`GET /jobs/job-1`; it now sees `completed` together with the result. On our machines this
whole chain takes around 25 milliseconds.

**Workflow A** stops after storage: the job goes from `queued` straight to `completed` and has no
report. **Workflow C** skips storage: the gateway first checks that the measurement exists
(otherwise `404` and no job at all), then sends the request directly to analytics. Its job goes
`queued → analyzed → completed`.

Every status names the stage the job has reached, so a stuck job tells you where it is stuck.
A failed job names the stage that failed.

## Why it is built this way

**Queues between stages.** The gateway can answer immediately because it only has to hand the
work over. Each stage can be stopped, restarted or scaled without the others noticing: if
analytics is down, requests simply wait in its queue and are processed when it comes back.

**No memory in the services.** None of our services keeps anything between two messages. All
state is in Redis or Garage. That is what makes it safe to restart a container or run two
copies of a service: both copies read and write the same shared state, so to a client they look
like one. We run two gateways and two analytics workers on Kubernetes to show this.

**The right store for each kind of state.** Jobs and descriptions are small and change often,
and several services touch them; Redis fits that. Raw measurements and reports are documents
that should stay around; an object store fits that. The analysis exists exactly once, inside
its report. The job only points to the report, and the gateway joins the two when you ask.

**Each service updates only its own fields.** If services read a whole job, changed one field
and wrote it back, two services finishing at the same moment could overwrite each other.
Writing single fields avoids that. On top of that, all status changes go through one small
script that runs inside Redis and only allows forward moves (for example `stored → analyzed`,
never `completed → analyzed`).

**Prepared for messages arriving twice.** RabbitMQ promises that a message arrives *at least*
once, not exactly once: if a service crashes after doing its work but before confirming, the
message comes again. We make that harmless. File names are derived from ids, so a second write
overwrites the same file instead of creating a new one; a repeated status change does nothing;
and analytics skips jobs that are already past analysis. A service confirms a message only after
its work is saved, so a crash means "do it again", never "lost".

**Job first, then the message.** The gateway saves the job before it publishes. Otherwise a
fast consumer could receive work for a job that does not exist yet. If publishing then fails,
the gateway deletes the job again and answers `503`, so no job is left hanging in `queued`.

**One queue in, one queue out.** Each consumer reads one queue and writes to at most one (plus
the error queue). That keeps the pipeline easy to follow: you can read the whole flow from the
queue table above.

**Failures that cannot be fixed by retrying are not retried.** A broken message or a job that
does not exist is dropped and logged; a real failure is recorded as a `failed_…` status. Only
temporary problems (Redis or RabbitMQ briefly unreachable) send the message back to the queue.

## Docker Compose and Kubernetes

The same four images run in both. **Docker Compose** is for running everything on one machine:
one command starts the whole stack, health checks make the services wait until RabbitMQ, Redis
and Garage are ready, and named volumes keep the data across `docker compose down` and `up`.
Configuration comes from `.env` if it exists, otherwise from demo defaults in the Compose file.

**Kubernetes** (Minikube) runs the same system as Deployments in the namespace `aic`. Redis,
Garage and RabbitMQ each get a persistent volume. Because such a volume can only be attached
once, these three use the `Recreate` update strategy: the old pod stops before the new one
starts, instead of both wanting the volume at the same time. The gateway and analytics run
with two replicas. Only the gateway has an outside address (NodePort 30080); the consumers do
not need one because nobody calls them, they pull their work from RabbitMQ.

## Where things are in the repository

| Path | What is there |
|---|---|
| `services/api_gateway/`, `storage_service/`, `analytics_service/`, `report_service/` | the four services |
| `services/aic_common/` | shared code: fixed names, RabbitMQ, Redis and S3 helpers |
| `services/tests/` | unit tests (no running stack needed) |
| `tests/` | end-to-end tests against a running stack |
| `docker-compose.yml`, `services/Dockerfile`, `s3/` | Compose setup, images, Garage config and bucket setup |
| `k8s/manifests/` | Kubernetes manifests |
| `scripts/` | ping simulator, evidence collection, bucket listing helpers |
| `bruno/` | a Bruno collection for manual requests |
| `evidence/`, `report.pdf` | the outputs behind our report, and the report |

## How to run it

```bash
docker compose up --build
```

That is the whole start on Docker Compose. The gateway is then at `http://localhost:8080`
(`curl -s localhost:8080/health`). Stop with `docker compose down`; add `-v` to also delete all
data. For Kubernetes: `minikube start`, `make k8s-images`, `kubectl apply -f k8s/manifests/`,
then `kubectl port-forward -n aic svc/api-gateway 18080:8080` and use
`http://127.0.0.1:18080`.

To run the tests you need a Python environment once
(`python3 -m venv .venv && . .venv/bin/activate && pip install -r services/requirements-dev.txt -r tests/requirements.txt -r scripts/requirements.txt`).
Then `cd services && pytest` runs the unit tests and
`cd tests && API_BASE_URL=http://localhost:8080 pytest` the end-to-end tests.

The complete step-by-step check from a fresh clone, for Compose and Minikube with the expected
output of every step, is in [`FRESH_CLONE_TEST.md`](FRESH_CLONE_TEST.md).

## Testing your own part by hand

With the stack running, this is how each of us can watch our own component do its job. The
commands assume these helpers in a bash terminal at the repository root:

```bash
API=http://localhost:8080
post() { curl -s -X POST "$API$1" -H 'Content-Type: application/json' -d @"$2"; echo; }
jget() { python3 -c "import sys, json; print(json.load(sys.stdin)['$1'])"; }
show() { curl -s "$API$1"; echo; }
```

A good habit for every part: keep `docker compose logs -f <service>` open in a second terminal.
Every log line about a message names its job id, so `docker compose logs | grep <job_id>`
follows one job through all services.

A second good habit: **stop your service and watch what happens.** Because of the queues,
nothing breaks; work piles up in front of you and is processed once you start again. That is
the clearest proof that the stages are independent.

### API Gateway (Yaron)

```bash
B=$(post /measurements/analyze evidence/requests/workflow-b.json); echo "$B"
show /jobs/$(echo "$B" | jget job_id)
curl -s -w '  HTTP %{http_code}\n' -X POST $API/measurements -H 'Content-Type: application/json' -d '{}'
curl -s -w '  HTTP %{http_code}\n' $API/jobs/job-does-not-exist
```

What you should see: the POST answers at once with `queued`; the job then shows the result
joined from its report; the empty body is `400`, the unknown job `404`, both without a job id.
For `503`, stop RabbitMQ (`docker compose stop rabbitmq`), post again, check that the number of
`job:*` keys in Redis did not change, and start RabbitMQ again. The CSV view:
`curl -s -i "$API/reports/r-<id>?format=csv"`.

### Storage Service (Sebastian)

```bash
A=$(post /measurements evidence/requests/workflow-a.json); M=$(echo "$A" | jget measurement_id)
show /jobs/$(echo "$A" | jget job_id)                         # completed, no report_id
docker compose exec redis redis-cli HGETALL meas:$M          # your metadata
docker compose exec -T api-gateway python - measurements h1-h2/$M.json < scripts/get_object.py
docker compose logs storage-service | grep "$M"
```

What you should see: the raw file in the `measurements` bucket, the description in Redis with
its `object_path`, and the job `completed`. In the logs: *Stored raw measurement*, *Saved
metadata*, *Marked job … as completed*. For Workflow B the job goes to `stored` and you log
*Published analysis request*. To see `failed_measurement_storage`, stop Garage
(`docker compose stop garage`), post a measurement, wait about 20 seconds, check the job, then
`docker compose start garage`. The crash-before-acknowledge drill is
`bash scripts/collect_evidence.sh drill redelivery`.

### QoS Analytics Service (Attila)

```bash
A=$(post /measurements evidence/requests/workflow-a.json); M=$(echo "$A" | jget measurement_id); sleep 1
C=$(post /measurements/$M/analyze evidence/requests/workflow-c.json); sleep 1
show /jobs/$(echo "$C" | jget job_id)
docker compose logs analytics-service | tail -n 5
```

What you should see: average 12.2, min 10, max 15, jitter 1.8, threshold 25, no anomaly,
`nominal`. Workflow B (`workflow-b.json`) gives 17.4 / 9 / 45 / jitter 18.0 / `critical`. An
unknown analysis (`evidence/requests/analysis-unknown.json`) gives `failed_analysis`. To watch the
`analyzed` status, stop the report service first (`docker compose stop report-service`), run
Workflow C, check the job, then start it again. For two workers:
`docker compose up -d --scale analytics-service=2`, run the ping script, and count the analyses per container with
`docker compose logs --no-color --since 1m analytics-service | grep ' analyzed ' | cut -d' ' -f1 | sort | uniq -c`.
Do not use `tail` on these logs: Compose prints them container by container, so `tail` only
shows the last container. The calculations alone are tested with
`cd services && pytest tests/test_qos.py`.

### Report Service (Ioana)

```bash
A=$(post /measurements evidence/requests/workflow-a.json); M=$(echo "$A" | jget measurement_id); sleep 1
post /measurements/$M/analyze evidence/requests/workflow-c.json; sleep 1
post /measurements/$M/analyze evidence/requests/workflow-c.json; sleep 1
show /reports/r-${M#m-}
docker compose exec -T api-gateway python - < scripts/list_buckets.py | grep -c "r-${M#m-}"
docker compose exec -T api-gateway python - < scripts/list_buckets.py | grep -ci csv
```

What you should see: the report contains `report_id`, `job_id`, `measurement_id` and the
`result`; after two analyses there is still exactly **one** object for that measurement, and its
`job_id` is the second job; the bucket contains no CSV files (`0`). In the logs: *Received
analysis.completed*, *Stored report*, *Job … completed*. `failed_report_storage` is shown by
`bash scripts/collect_evidence.sh drill failed-report-storage` (it stops Garage at the right
moment).

### Infrastructure (Oliver)

```bash
docker compose ps -a                                       # all up, backing services healthy, garage-init exited 0
docker volume ls --filter name=measurement-pipeline        # the named volumes
docker compose exec redis redis-cli CONFIG GET appendonly  # yes
docker compose exec rabbitmq rabbitmqctl list_queues name durable messages consumers
```

Persistence: run a workflow, then `docker compose down` and `docker compose up -d`; the job,
measurement and report are still there. After `docker compose down -v` they are gone (`404`).
The RabbitMQ management UI is available with `make up-dev` at `http://localhost:15672`
(user `aic`, password `aic-demo-rabbitmq-pw`). On Minikube:
`kubectl get pods,deployments,services,pvc,jobs -n aic`, two replicas for gateway and
analytics, and `kubectl logs -n aic -l app=analytics-service --prefix --tail=-1 | grep ' analyzed ' | cut -d' ' -f1 | sort | uniq -c`
shows both pods working.
