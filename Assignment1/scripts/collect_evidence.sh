#!/usr/bin/env bash
# Collects the evidence listed in evidence/README.md into evidence/.
#
# Run from bash (Linux, macOS, WSL or Git Bash). Every file starts each entry
# with "$ <command>" followed by what the command printed, so each claim in the
# report can be traced to the command that produced it. Re-running a section
# appends to its files; delete evidence/<dir>/ first for a clean run.
#
#   bash scripts/collect_evidence.sh up        # docker compose up --build -d, ps
#   bash scripts/collect_evidence.sh api       # workflows A/B/C, report JSON+CSV, errors, duplicates, simulator
#   bash scripts/collect_evidence.sh state     # RabbitMQ queues, buckets and objects, Redis, logs of one job
#   bash scripts/collect_evidence.sh drills    # stages, 503, failure statuses, redelivery, durability, replicas
#                                              # (stops, starts and restarts containers)
#   bash scripts/collect_evidence.sh drill <name>  # one drill: stages, 503, failed-measurement-storage,
#                                              # failed-analysis, failed-report-storage, redelivery,
#                                              # durability, replicas
#   bash scripts/collect_evidence.sh tests     # unit tests and end-to-end tests (needs pytest on the host)
#   bash scripts/collect_evidence.sh k8s-apply # kubectl apply and wait (images loaded with `make k8s-images`)
#   bash scripts/collect_evidence.sh k8s       # needs, in another terminal:
#                                              #   kubectl port-forward -n aic svc/api-gateway 18080:8080
#   bash scripts/collect_evidence.sh compose   # up + api + state + drills
#
# Requirements on the host: bash, curl, python3 (PY=python to override), and
# pyyaml for the simulator (pip install -r scripts/requirements.txt).

set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

API=${API:-http://localhost:8080}
K8S_API=${K8S_API:-http://127.0.0.1:18080}
PY=${PY:-$(command -v python3 || command -v python)}
DC="docker compose"
REQ=evidence/requests
LIST_BUCKETS="$DC exec -T api-gateway python - < scripts/list_buckets.py"

# --- helpers ------------------------------------------------------------------

# ev <file> <command>: append "$ <command>" and its output to evidence/<file>.
ev() {
  local file="evidence/$1"
  mkdir -p "$(dirname "$file")"
  { printf '$ %s\n' "$2"; bash -c "$2" 2>&1; printf '\n'; } | tee -a "$file"
}

# note <file> <text>: a comment line for the reader of the evidence file.
note() {
  mkdir -p "$(dirname "evidence/$1")"
  printf '# %s\n' "$2" | tee -a "evidence/$1"
}

# post <file> <path> <json file> / get <file> <path>: HTTP call plus status code.
post() { ev "$1" "curl -s -w '\nHTTP %{http_code}' -X POST '$API$2' -H 'Content-Type: application/json' -d @$3"; }
get() { ev "$1" "curl -s -w '\nHTTP %{http_code}' '$API$2'"; }

# field <file> <key>: <key> of the last JSON object printed into evidence/<file>.
field() {
  "$PY" - "evidence/$1" "$2" <<'PYEOF'
import json, sys
path, key = sys.argv[1:]
with open(path, encoding="utf-8") as handle:
    objects = [line for line in handle if line.startswith("{")]
print(json.loads(objects[-1])[key])
PYEOF
}

job_status() {
  curl -s "$API/jobs/$1" | "$PY" -c 'import json, sys; print(json.load(sys.stdin).get("status", "?"))'
}

# wait_for <job_id> <regex>: poll the job until its status matches, at most 60 s.
wait_for() {
  local status=""
  for _ in $(seq 1 120); do
    status=$(job_status "$1")
    [[ $status =~ ^($2)$ ]] && return 0
    sleep 0.5
  done
  echo "!! job $1 is still '$status', expected $2" >&2
  return 1
}

wait_for_gateway() {
  for _ in $(seq 1 90); do
    curl -sf "$API/health" >/dev/null && return 0
    sleep 2
  done
  echo "!! gateway at $API is not answering" >&2
  return 1
}

wait_for_rabbitmq() {
  until $DC exec -T rabbitmq rabbitmq-diagnostics -q ping >/dev/null 2>&1; do sleep 2; done
}

report_id_for() { echo "r-${1#m-}"; }

# --- sections -----------------------------------------------------------------

up() {
  ev compose/up.txt "$DC up --build -d"
  wait_for_gateway
  ev compose/ps.txt "$DC ps"
  ev compose/ps.txt "$DC images"
}

api() {
  wait_for_gateway
  ev api/health.txt "curl -s $API/health"

  local f=api/workflow-a.txt
  note $f "Workflow A: store only. Expected: 202 queued at once, then completed, no report_id."
  post $f /measurements $REQ/workflow-a.json
  local ja ma; ja=$(field $f job_id); ma=$(field $f measurement_id)
  wait_for "$ja" 'completed|failed_.*'
  get $f "/jobs/$ja"
  get $f "/measurements/$ma"

  f=api/workflow-b.txt
  note $f "Workflow B: store and analyze. Expected: avg 17.4, min 9, max 45, anomaly, critical."
  post $f /measurements/analyze $REQ/workflow-b.json
  local jb mb; jb=$(field $f job_id); mb=$(field $f measurement_id)
  ev $f "for i in 1 2 3 4 5 6; do curl -s $API/jobs/$jb; echo; sleep 0.3; done"
  wait_for "$jb" 'completed|failed_.*'
  get $f "/jobs/$jb"

  f=api/workflow-c.txt
  note $f "Workflow C on the Workflow A measurement, threshold 25. Expected: avg 12.2, min 10, max 15, nominal."
  post $f "/measurements/$ma/analyze" $REQ/workflow-c.json
  local jc; jc=$(field $f job_id)
  wait_for "$jc" 'completed|failed_.*'
  get $f "/jobs/$jc"

  f=api/report.txt
  local ra; ra=$(report_id_for "$ma")
  note $f "One report, two representations: the stored JSON, and CSV rendered on read."
  get $f "/reports/$ra"
  ev $f "curl -s -i '$API/reports/$ra?format=csv'"

  f=api/duplicates.txt
  note $f "Analyze measurement $ma a second time: same report_id, one object, report names the latest job."
  post $f "/measurements/$ma/analyze" $REQ/workflow-c.json
  local jc2; jc2=$(field $f job_id)
  wait_for "$jc2" 'completed|failed_.*'
  get $f "/jobs/$jc2"
  get $f "/reports/$ra"
  ev $f "$LIST_BUCKETS | grep -c '$ra'"

  f=api/errors.txt
  note $f "400: invalid bodies create no job."
  post $f /measurements $REQ/invalid-empty.json
  post $f /measurements $REQ/invalid-missing-field.json
  post $f /measurements $REQ/invalid-no-samples.json
  post $f /measurements/analyze $REQ/workflow-a.json
  note $f "404: unknown ids. Workflow C on an unknown measurement is rejected before a job exists."
  get $f /jobs/job-does-not-exist
  get $f /measurements/m-does-not-exist
  get $f /reports/r-does-not-exist
  post $f /measurements/m-does-not-exist/analyze $REQ/workflow-c.json
  note $f "400: unknown report format."
  get $f "/reports/$ra?format=xml"

  f=api/simulator.txt
  note $f "The template's ping script against the Compose stack (2 rounds, store and analyze)."
  ev $f "$PY scripts/measurement_simulator.py --config $REQ/simulator.yaml --api $API"
}

state() {
  local ma mb jb
  ma=$(field api/workflow-a.txt measurement_id)
  jb=$(field api/workflow-b.txt job_id)
  mb=$(field api/workflow-b.txt measurement_id)

  ev compose/ps.txt "$DC ps"
  ev compose/volumes.txt "docker volume ls --filter name=measurement-pipeline"

  local f=rabbitmq/queues.txt
  note $f "The durable queues and their consumers (one per consumer replica)."
  ev $f "$DC exec -T rabbitmq rabbitmqctl list_queues name durable messages consumers"

  f=rabbitmq/one-job-through-all-services.txt
  note $f "Job $jb (Workflow B) in the logs of the gateway and the three consumers."
  ev $f "$DC logs --no-color api-gateway storage-service analytics-service report-service | grep '$jb'"

  f=storage/buckets.txt
  note $f "Raw measurements and reports in Garage. The second command counts CSV objects: expected 0."
  ev $f "$LIST_BUCKETS"
  ev $f "$LIST_BUCKETS | grep -ci 'csv'"
  ev storage/raw-measurement.txt "$DC exec -T api-gateway python - measurements h1-h3/$mb.json < scripts/get_object.py"
  ev storage/report-object.txt "$DC exec -T api-gateway python - reports $(report_id_for "$mb").json < scripts/get_object.py"

  f=redis/state.txt
  note $f "Job hashes hold references (report_id), never a copy of the analysis."
  ev $f "$DC exec -T redis redis-cli CONFIG GET appendonly"
  ev $f "$DC exec -T redis redis-cli KEYS 'job:*'"
  ev $f "$DC exec -T redis redis-cli HGETALL job:$jb"
  ev $f "$DC exec -T redis redis-cli HGETALL meas:$mb"
  ev $f "$DC exec -T redis redis-cli HGETALL meas:$ma"
}

drill_stages() {
  local f j
  f=drills/stages.txt
  note $f "Each status names a stage: hold analytics and report, then start them one by one."
  ev $f "$DC stop analytics-service report-service"
  post $f /measurements/analyze $REQ/workflow-b.json
  j=$(field $f job_id)
  wait_for "$j" stored
  get $f "/jobs/$j"
  ev $f "$DC exec -T rabbitmq rabbitmqctl list_queues name messages consumers"
  ev $f "$DC start analytics-service"
  wait_for "$j" analyzed
  get $f "/jobs/$j"
  ev $f "$DC exec -T rabbitmq rabbitmqctl list_queues name messages consumers"
  ev $f "$DC start report-service"
  wait_for "$j" completed
  get $f "/jobs/$j"
}

drill_503() {
  local f
  f=api/errors.txt
  note $f "503: RabbitMQ is down. The job is deleted again, so the number of job keys does not change."
  ev $f "$DC exec -T redis sh -c \"redis-cli --scan --pattern 'job:*' | wc -l\""
  ev $f "$DC stop rabbitmq"
  post $f /measurements $REQ/workflow-a.json
  ev $f "$DC exec -T redis sh -c \"redis-cli --scan --pattern 'job:*' | wc -l\""
  ev $f "$DC start rabbitmq"
  wait_for_rabbitmq
  sleep 8   # consumers reconnect every 5 s
}

drill_failed_measurement_storage() {
  local f j
  f=drills/failed-measurement-storage.txt
  note $f "Garage is down while a measurement is stored. Expected: failed_measurement_storage."
  ev $f "$DC stop garage"
  post $f /measurements $REQ/workflow-a.json
  j=$(field $f job_id)
  wait_for "$j" 'failed_.*|completed'
  get $f "/jobs/$j"
  ev $f "$DC logs --no-color storage-service | grep '$j'"
  ev $f "$DC start garage"
}

drill_failed_analysis() {
  local f j m
  f=drills/failed-analysis.txt
  note $f "An analysis the service cannot compute (unknown metric). Expected: failed_analysis."
  post $f /measurements $REQ/workflow-a.json
  m=$(field $f measurement_id)
  wait_for "$(field $f job_id)" completed
  post $f "/measurements/$m/analyze" $REQ/analysis-unknown.json
  j=$(field $f job_id)
  wait_for "$j" 'failed_.*|completed'
  get $f "/jobs/$j"
  ev $f "$DC logs --no-color analytics-service | grep '$j'"
}

drill_failed_report_storage() {
  local f j
  f=drills/failed-report-storage.txt
  note $f "Garage goes down after the analysis, before the report is written. Expected: failed_report_storage."
  ev $f "$DC stop report-service"
  post $f /measurements/analyze $REQ/workflow-b.json
  j=$(field $f job_id)
  wait_for "$j" analyzed
  get $f "/jobs/$j"
  ev $f "$DC stop garage"
  note $f "--no-deps: a plain 'start' would also start Garage, a dependency of the report service."
  ev $f "$DC up -d --no-deps report-service"
  wait_for "$j" 'failed_.*|completed'
  get $f "/jobs/$j"
  ev $f "$DC logs --no-color report-service | grep '$j'"
  ev $f "$DC start garage"
}

drill_redelivery() {
  local f j m
  f=drills/redelivery.txt
  note $f "At-least-once: storage exits after writing but before the ack; RabbitMQ redelivers."
  note $f "Expected: the job completes once, and the bucket holds one object for the measurement."
  ev $f "$DC -f docker-compose.yml -f $REQ/drill-crash-before-ack.yml up -d storage-service"
  post $f /measurements $REQ/workflow-a.json
  j=$(field $f job_id); m=$(field $f measurement_id)
  wait_for "$j" 'completed|failed_.*'
  sleep 15   # Docker restarts the container; it reconnects and gets the message again
  get $f "/jobs/$j"
  ev $f "docker inspect --format 'RestartCount={{.RestartCount}}' \$($DC ps -q storage-service)"
  ev $f "$DC logs --no-color storage-service | grep -E 'DRILL|$j'"
  ev $f "$LIST_BUCKETS | grep -c '$m'"
  ev $f "$DC up -d storage-service"
}

drill_durability() {
  local f j m
  f=redis/durability.txt
  note $f "Restarting Redis, Garage, and the whole stack keeps jobs, measurements and reports."
  post $f /measurements/analyze $REQ/workflow-b.json
  j=$(field $f job_id); m=$(field $f measurement_id)
  wait_for "$j" completed
  ev $f "$DC restart redis"
  sleep 3
  get $f "/jobs/$j"
  ev $f "$DC restart garage"
  sleep 5
  get $f "/reports/$(report_id_for "$m")"
  ev $f "$DC down"
  ev $f "$DC up -d"
  wait_for_gateway
  get $f "/jobs/$j"
  get $f "/measurements/$m"
  get $f "/reports/$(report_id_for "$m")"
  note $f "down -v deletes the volumes by design: afterwards the same job is unknown (404)."
  ev $f "$DC down -v"
  ev $f "$DC up -d"
  wait_for_gateway
  get $f "/jobs/$j"
}

drill_replicas() {
  local f
  f=compose/replicas.txt
  note $f "Two analytics replicas share measurement.analysis.requested; results do not change."
  ev $f "$DC up -d --scale analytics-service=2"
  wait_for_gateway
  sleep 8
  ev $f "$DC ps analytics-service"
  ev $f "$PY scripts/measurement_simulator.py --config $REQ/simulator.yaml --api $API"
  sleep 5
  ev $f "$DC logs --no-color analytics-service | grep ' analyzed ' | tail -n 20"
}

drills() {
  wait_for_gateway
  drill_stages
  drill_503
  drill_failed_measurement_storage
  drill_failed_analysis
  drill_failed_report_storage
  drill_redelivery
  drill_durability
  drill_replicas
}

tests() {
  # Needs the test dependencies on the host:
  #   pip install -r services/requirements-dev.txt -r tests/requirements.txt
  ev tests/unit.txt "cd services && $PY -m pytest -q -p no:cacheprovider"
  wait_for_gateway
  ev tests/e2e.txt "cd tests && API_BASE_URL=$API $PY -m pytest -v -p no:cacheprovider"
}

k8s_apply() {
  ev k8s/apply.txt "kubectl apply -f k8s/manifests/"
  ev k8s/apply.txt "kubectl wait -n aic --for=condition=complete job/garage-init --timeout=180s"
  ev k8s/apply.txt "kubectl wait -n aic --for=condition=available deployment --all --timeout=300s"
}

k8s() {
  API=$K8S_API
  wait_for_gateway
  local f=k8s/get.txt
  ev $f "kubectl get pods,deployments,services,pvc,jobs -n aic -o wide"
  ev $f "kubectl get deployments -n aic -o custom-columns=NAME:.metadata.name,REPLICAS:.spec.replicas,STRATEGY:.spec.strategy.type"

  ev k8s/health.txt "curl -s $API/health"
  ev k8s/health.txt "minikube ssh 'curl -s localhost:30080/health'"

  f=k8s/workflow-b.txt
  note $f "Workflow B end to end on the cluster, through the port-forward."
  post $f /measurements/analyze $REQ/workflow-b.json
  local j; j=$(field $f job_id)
  wait_for "$j" 'completed|failed_.*'
  get $f "/jobs/$j"

  ev k8s/simulator.txt "$PY scripts/measurement_simulator.py --config $REQ/simulator.yaml --api $API"
  sleep 5

  f=k8s/replica-logs.txt
  note $f "Both replicas of the gateway and of the analytics service take work."
  ev $f "kubectl logs -n aic -l app=api-gateway --prefix --tail=-1 | grep 'Accepted job' | tail -n 12"
  ev $f "kubectl logs -n aic -l app=analytics-service --prefix --tail=-1 | grep ' analyzed ' | tail -n 12"
  ev $f "kubectl logs -n aic deploy/storage-service --tail=10"
  ev $f "kubectl logs -n aic deploy/report-service --tail=10"
}

case "${1:-}" in
  up) up ;;
  api) api ;;
  state) state ;;
  drills) drills ;;
  drill) wait_for_gateway; "drill_${2//-/_}" ;;
  tests) tests ;;
  k8s-apply) k8s_apply ;;
  k8s) k8s ;;
  compose) up; api; state; drills ;;
  *) sed -n '2,25p' "$0"; exit 2 ;;
esac
