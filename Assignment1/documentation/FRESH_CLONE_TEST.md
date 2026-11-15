# Fresh-clone test: Docker Compose and Minikube

A step-by-step check that the project works on a machine that has never run it. Run the
commands in order; each step says what you should see. If a step shows something else, stop
there: the later steps depend on it.

Commands are for bash (Linux, macOS, WSL, Git Bash). PowerShell differences are at the end.

**What "it works" means:** 284 unit tests pass, the stack starts with `docker compose up
--build` alone (no `.env`), 20 end-to-end tests pass against Compose *and* against Minikube,
and the manual checks below show the numbers from the assignment.

---

## 0. Before you start

**Tools:** Git, Docker with Compose v2 (`docker compose version`), Python 3.10 or newer, and for
part B `minikube` and `kubectl`. Port `8080` must be free.

**Remove leftovers from earlier runs.** The Compose project name is fixed
(`measurement-pipeline`), so a new clone in another folder would reuse the old containers and,
more importantly, the old *volumes* (old data, old credentials). For a really fresh test:

```bash
# in your old checkout, or anywhere: the project name is the same
docker compose -p measurement-pipeline down -v
docker volume ls | grep measurement-pipeline     # expect: no output
minikube delete                                   # only if you want a brand-new cluster too
```

---

## 1. Clone and prepare the test tools

```bash
git clone <repository-url> group-05-fresh
cd group-05-fresh
ls -a | grep env          # expect: only .env.example, no .env
```

The test suites and the ping script run on your machine, so they need a few Python packages.
A virtual environment keeps them out of your system Python (`.venv/` is gitignored):

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r services/requirements-dev.txt -r tests/requirements.txt -r scripts/requirements.txt
```

## 2. Unit tests (no stack needed)

```bash
(cd services && pytest -q)
```

Expect: `284 passed`. These test each service on its own with fake Redis, S3 and RabbitMQ.

---

# Part A: Docker Compose

## A1. Start the stack with the one required command

Open **terminal 1** in the repository and run exactly:

```bash
docker compose up --build
```

The first build takes a few minutes. Expect, in this order:

- `garage-init-1` prints `bucket measurements ready`, `bucket reports ready`,
  `bucket errors ready` and exits with code 0.
- `storage-service-1`, `analytics-service-1`, `report-service-1` each print
  `Consuming queue …`.
- `api-gateway-1` prints `Uvicorn running on http://0.0.0.0:8080`.

Leave this terminal running; it shows the logs of every service live. All further commands go
in **terminal 2** (repository folder, `. .venv/bin/activate` again).

## A2. Everything is up

```bash
docker compose ps -a
```

Expect: `rabbitmq`, `redis`, `garage` and `api-gateway` are `Up … (healthy)`; the three consumers
are `Up`; `garage-init` is `Exited (0)` (it is a one-shot job). Then:

```bash
curl -s localhost:8080/health; echo
```

Expect: `{"status":"UP","service":"api-gateway"}`.

## A3. End-to-end tests

```bash
(cd tests && API_BASE_URL=http://localhost:8080 pytest -v)
```

Expect: `20 passed` (the 6 public tests from the template and 14 of ours). In terminal 1 you
see the requests flowing through all four services.

## A4. The workflows by hand

Three small helpers so you do not have to copy ids around (on Windows/Git Bash use `python`
instead of `python3` if needed):

```bash
API=http://localhost:8080
post() { curl -s -X POST "$API$1" -H 'Content-Type: application/json' -d @"$2"; echo; }
jget() { python3 -c "import sys, json; print(json.load(sys.stdin)['$1'])"; }
show() { curl -s "$API$1"; echo; }
```

**Workflow A: store only.**

```bash
A=$(post /measurements evidence/requests/workflow-a.json); echo "$A"
JOB_A=$(echo "$A" | jget job_id); M_A=$(echo "$A" | jget measurement_id)
show /jobs/$JOB_A
show /measurements/$M_A
```

Expect: the POST answers at once with `"status":"queued"`. The job is then `completed` with **no**
`report_id`. The measurement shows hosts `h1`/`h2` and an `object_path` like
`measurements/h1-h2/m-….json`.

**Workflow C: analyze that stored measurement (threshold 25).**

```bash
C=$(post /measurements/$M_A/analyze evidence/requests/workflow-c.json); echo "$C"
JOB_C=$(echo "$C" | jget job_id); R_A="r-${M_A#m-}"
show /jobs/$JOB_C
```

Expect: `completed`, `report_id` = `r-` + the same suffix as the measurement, and in `result`:
`average_latency_ms 12.2`, `min 10`, `max 15`, `threshold_ms 25`, `anomaly_detected false`,
`quality nominal`.

**The report as JSON and as CSV.**

```bash
show /reports/$R_A
curl -s -i "$API/reports/$R_A?format=csv"
```

Expect: JSON with `report_id`, `job_id`, `measurement_id`, `result`. The CSV answer has
`content-type: text/csv`, one header line and one data line with the same values.

**Workflow B: store and analyze.**

```bash
B=$(post /measurements/analyze evidence/requests/workflow-b.json); echo "$B"
JOB_B=$(echo "$B" | jget job_id); M_B=$(echo "$B" | jget measurement_id)
show /jobs/$JOB_B
```

Expect: `completed` with `average_latency_ms 17.4`, `min 9`, `max 45`, `jitter_ms 18.0`,
`threshold_ms 30`, `anomaly_detected true`, `quality critical`.

**One job through all four services:**

```bash
docker compose logs --no-color | grep "$JOB_B"
```

Expect: lines from `api-gateway` (Accepted job), `storage-service` (Stored raw measurement,
Marked job as stored, Published analysis request), `analytics-service` (analyzed (critical)) and
`report-service` (Received …, Job … completed). The timestamps show the order.

## A5. Each status is a pipeline stage

Hold the last two stages, then release them one at a time:

```bash
docker compose stop analytics-service report-service
S=$(post /measurements/analyze evidence/requests/workflow-b.json); JOB_S=$(echo "$S" | jget job_id)
sleep 2; show /jobs/$JOB_S                                   # expect: "stored"
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
#   expect: measurement.analysis.requested 1 message, 0 consumers
docker compose start analytics-service; sleep 8; show /jobs/$JOB_S   # expect: "analyzed"
docker compose start report-service;    sleep 8; show /jobs/$JOB_S   # expect: "completed"
```

This shows that nothing is lost while a consumer is down: the message waits in its queue.

## A6. Error codes

```bash
curl -s -w '  HTTP %{http_code}\n' -X POST $API/measurements -H 'Content-Type: application/json' -d '{}'
curl -s -w '  HTTP %{http_code}\n' -X POST $API/measurements -H 'Content-Type: application/json' -d @evidence/requests/invalid-no-samples.json
curl -s -w '  HTTP %{http_code}\n' $API/jobs/job-does-not-exist
curl -s -w '  HTTP %{http_code}\n' -X POST $API/measurements/m-does-not-exist/analyze -H 'Content-Type: application/json' -d @evidence/requests/workflow-c.json
```

Expect: `400`, `400`, `404`, `404`, each with a body `{"error": "…"}` and no `job_id`.

**503 and rollback when RabbitMQ is down:**

```bash
docker compose exec redis sh -c "redis-cli --scan --pattern 'job:*' | wc -l"   # note the number
docker compose stop rabbitmq
curl -s -w '  HTTP %{http_code}\n' -X POST $API/measurements -H 'Content-Type: application/json' -d @evidence/requests/workflow-a.json
docker compose exec redis sh -c "redis-cli --scan --pattern 'job:*' | wc -l"   # same number as before
docker compose start rabbitmq; sleep 15                                          # consumers reconnect every 5 s
```

Expect: `{"error":"message broker unavailable"} HTTP 503`, and the job count does not change (the
job was created and deleted again).

## A7. No duplicates: analyze the same measurement again

```bash
C2=$(post /measurements/$M_A/analyze evidence/requests/workflow-c.json); JOB_C2=$(echo "$C2" | jget job_id)
sleep 2; show /jobs/$JOB_C2                       # same report_id as before
show /reports/$R_A                                 # "job_id" is now $JOB_C2
echo "new job: $JOB_C2"
docker compose exec -T api-gateway python - < scripts/list_buckets.py | grep -c "$R_A"     # expect: 1
docker compose exec -T api-gateway python - < scripts/list_buckets.py | grep -ci csv       # expect: 0
```

## A8. Where the state lives

```bash
docker compose exec redis redis-cli CONFIG GET appendonly     # expect: appendonly yes
docker compose exec redis redis-cli HGETALL job:$JOB_B        # expect: only measurement_id, status, report_id
docker compose exec redis redis-cli HGETALL meas:$M_B         # the measurement metadata
docker compose exec -T api-gateway python - < scripts/list_buckets.py
docker compose exec -T api-gateway python - reports r-${M_B#m-}.json < scripts/get_object.py
docker compose exec rabbitmq rabbitmqctl list_queues name durable messages consumers
```

Expect: the job hash holds references only, never the analysis. The bucket listing shows raw
measurements under `measurements/` and `r-….json` under `reports/`. The queue listing shows four
durable queues; the three pipeline queues have one consumer each and `measurement.failed` has 0.

## A9. Ping script and replicas

```bash
python3 scripts/measurement_simulator.py --config evidence/requests/simulator.yaml --api $API
```

Expect: 2 rounds × 3 links, every line `HTTP 202`. Now with two analytics replicas:

```bash
docker compose up -d --scale analytics-service=2
sleep 10
python3 scripts/measurement_simulator.py --config evidence/requests/simulator.yaml --api $API
sleep 3
docker compose logs --no-color --since 1m analytics-service | grep ' analyzed '
docker compose logs --no-color --since 1m analytics-service | grep ' analyzed ' | cut -d' ' -f1 | sort | uniq -c
```

Expect: the 6 analyses of this run split between `analytics-service-1` and
`analytics-service-2` (typically 3 / 3); the second command counts them per container. Compose
prints the logs container by container, not in time order, so do not cut the list with `tail`:
that would hide the other container. Scale back afterwards:
`docker compose up -d --scale analytics-service=1`.

## A10. Failure statuses (optional, quick)

```bash
# failed_analysis: an analysis the service cannot compute
F=$(post /measurements/$M_A/analyze evidence/requests/analysis-unknown.json); sleep 2
show /jobs/$(echo "$F" | jget job_id)          # expect: "failed_analysis"

# failed_measurement_storage: Garage is down while a measurement is stored
docker compose stop garage
G=$(post /measurements evidence/requests/workflow-a.json); sleep 25
show /jobs/$(echo "$G" | jget job_id)          # expect: "failed_measurement_storage"
docker compose start garage
```

`failed_report_storage` needs a precise timing; `bash scripts/collect_evidence.sh drill
failed-report-storage` runs it (note: it appends its output to `evidence/`).

## A11. Persistence across restarts

```bash
docker compose restart redis; sleep 3
show /jobs/$JOB_B                     # still completed

docker compose down                   # terminal 1 stops too; that is expected
docker compose up -d
until curl -sf $API/health >/dev/null; do sleep 2; done
show /jobs/$JOB_B                     # still completed, result included
show /measurements/$M_B
show /reports/r-${M_B#m-}
```

Expect: the job, the measurement and the report survive both a single-container restart and
`down`/`up`. Only `down -v` deletes them:

```bash
docker compose down -v
docker compose up -d; until curl -sf $API/health >/dev/null; do sleep 2; done
curl -s -w '  HTTP %{http_code}\n' $API/jobs/$JOB_B      # expect: 404
docker compose down                   # free the resources before part B
```

---

# Part B: Kubernetes (Minikube)

## B1. Start the cluster and load the images

```bash
minikube start                        # add --memory=4096 if pods stay Pending later
make k8s-images
```

`make k8s-images` builds the five images with Compose and copies them into Minikube. Without
`make`:

```bash
docker compose build
for i in api-gateway storage-service analytics-service report-service garage-init; do minikube image load aic/$i:local; done
```

Check: `minikube image ls | grep aic/` lists the five `aic/…:local` images.

## B2. Deploy

```bash
kubectl apply -f k8s/manifests/
kubectl wait -n aic --for=condition=complete job/garage-init --timeout=180s
kubectl wait -n aic --for=condition=available deployment --all --timeout=300s
kubectl get pods,deployments,services,pvc,jobs -n aic
```

Expect:

- 9 pods `Running` plus `garage-init-…` `Completed`. On the very first start RabbitMQ may show
  `RESTARTS 1`; that is a known first-start race, described in the report (§6).
- `api-gateway` and `analytics-service` `2/2`, all others `1/1`.
- Services `api-gateway` (`NodePort 8080:30080`), `garage`, `rabbitmq`, `redis`.
- 4 PVCs `Bound`; `job.batch/garage-init` `Complete`.

```bash
kubectl get deployments -n aic -o custom-columns=NAME:.metadata.name,REPLICAS:.spec.replicas,STRATEGY:.spec.strategy.type
```

Expect: `Recreate` for garage, rabbitmq and redis, `RollingUpdate` for the four services.

## B3. Reach the gateway

In **terminal 3** (leave it running):

```bash
kubectl port-forward -n aic svc/api-gateway 18080:8080
```

Back in terminal 2:

```bash
API=http://127.0.0.1:18080
curl -s $API/health; echo                           # expect: {"status":"UP",…}
minikube ssh "curl -s localhost:30080/health"; echo  # the NodePort, from inside the node
```

## B4. End-to-end tests and a workflow on the cluster

The port-forward from B3 must still be running in terminal 3, and `API` must point at it in
**this** shell (it still says `localhost:8080` from part A otherwise, and Compose is down now):

```bash
API=http://127.0.0.1:18080
curl -s $API/health; echo                            # must answer before you go on
(cd tests && API_BASE_URL=$API pytest -v)            # expect: 20 passed
B=$(post /measurements/analyze evidence/requests/workflow-b.json); JOB_B=$(echo "$B" | jget job_id)
sleep 2; show /jobs/$JOB_B                           # expect: completed, 17.4 / 9 / 45 / critical
python3 scripts/measurement_simulator.py --config evidence/requests/simulator.yaml --api $API
```

(The helpers `post`, `jget`, `show` from A4 must exist in this shell; they use `$API`.)

## B5. Replicas, logs and state on the cluster

```bash
kubectl logs -n aic -l app=analytics-service --prefix --tail=-1 | grep ' analyzed ' | cut -d' ' -f1 | sort | uniq -c
kubectl logs -n aic deploy/storage-service --tail=10
kubectl logs -n aic deploy/report-service --tail=10
kubectl exec -n aic deploy/redis -- redis-cli HGETALL job:$JOB_B
kubectl exec -i -n aic deploy/api-gateway -- python - < scripts/list_buckets.py
```

Expect: the first command lists **two** analytics pods with a number of analyses each. The gateway replicas
both run, but the port-forward pins one pod, so you see traffic on one of them only; that is how
port-forward works (report §6).

## B6. Persistence on the cluster

```bash
kubectl rollout restart deployment -n aic redis
kubectl rollout status deployment -n aic redis
show /jobs/$JOB_B                                    # still completed
```

## B7. Clean up

```bash
kubectl delete namespace aic          # removes everything, data included
minikube stop
```

---

## Checklist

| Check | Expected |
|---|---|
| Unit tests | 284 passed |
| `docker compose up --build` without `.env` | all containers up, `garage-init` exit 0 |
| E2E tests on Compose | 20 passed |
| Workflow A / B / C by hand | completed; B: 17.4 / 9 / 45 / critical; C: 12.2 / 10 / 15 / nominal |
| Report JSON and CSV | same values, `text/csv`, 2 lines |
| Stages | stored → analyzed → completed while starting consumers one by one |
| 400 / 404 / 503 | as listed; job count unchanged on 503 |
| Second analysis | same `report_id`, one object, latest `job_id`; 0 CSV objects |
| Redis | `appendonly yes`; job hash has no analysis |
| Replicas (Compose) | both analytics containers analyze (count per container) |
| Persistence | survives restart and `down`/`up`; 404 after `down -v` |
| Minikube deploy | pods running, 2 replicas, 4 PVCs bound, `garage-init` complete |
| E2E tests on Minikube | 20 passed |
| Replicas (Minikube) | both analytics pods analyze |

## PowerShell notes

- Activate the venv with `.venv\Scripts\Activate.ps1`; use `curl.exe` instead of `curl`.
- Environment variable for the tests: `$env:API_BASE_URL="http://localhost:8080"; cd tests; pytest -v; cd ..`
- Instead of `< file`: `Get-Content scripts/list_buckets.py | docker compose exec -T api-gateway python -`.
- The `post`/`jget`/`show` helpers are bash; in PowerShell use Bruno (`bruno/`, environment
  "Local (docker compose)") for the manual workflows, or run part A4 in Git Bash.
