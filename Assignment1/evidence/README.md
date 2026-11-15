# Evidence checklist

Every text file lists each command as `$ <command>`, followed by its output; lines starting
with `#` say what the reader should expect. Most files are produced by
`scripts/collect_evidence.sh <section>` (see the README); the request bodies it sends are in
`requests/`. Screenshots go next to the text files as `.png`.

Tick a row only after reading the file and checking that the output shows what the row claims.

## Required API behavior (Compose)

| Done | Requirement | File | Section | Owner |
|---|---|---|---|---|
| [ ] | Workflow A: `202 queued` at once, then `completed`, metadata retrievable | `api/workflow-a.txt` | `api` | Yaron, Sebastian |
| [ ] | Workflow B: avg 17.4, min 9, max 45, anomaly, `critical` | `api/workflow-b.txt` | `api` | Attila, Ioana |
| [ ] | Workflow C on a stored measurement: avg 12.2, min 10, max 15, `nominal` | `api/workflow-c.txt` | `api` | Attila, Ioana |
| [ ] | Statuses `queued → stored → analyzed → completed`, queue lengths in between | `drills/stages.txt` | `drills` | Oliver |
| [ ] | Report as JSON and as CSV (`text/csv`, one header and one data row) | `api/report.txt` | `api` | Yaron |
| [ ] | 400, 404, and 503 with RabbitMQ stopped (job count unchanged) | `api/errors.txt` | `api`, `drills` | Yaron |
| [ ] | Second analysis: same `report_id`, one object, report names the latest job | `api/duplicates.txt` | `api` | Ioana |
| [ ] | Redelivery after a crash before the ack: one object, job completed once | `drills/redelivery.txt` | `drills` | Sebastian |
| [ ] | `failed_measurement_storage`, `failed_analysis`, `failed_report_storage` | `drills/failed-*.txt` | `drills` | Sebastian, Attila, Ioana |
| [ ] | Request from the template's ping script | `api/simulator.txt` | `api` | Oliver |

## Infrastructure (Compose)

| Done | Requirement | File | Section | Owner |
|---|---|---|---|---|
| [ ] | Stack starts with one command; four images, one per service | `compose/up.txt`, `compose/ps.txt` | `up` | Oliver |
| [ ] | Named volumes for Redis, Garage and RabbitMQ | `compose/volumes.txt` | `state` | Oliver |
| [ ] | Messages pass through RabbitMQ: queues, consumers, one job in all logs | `rabbitmq/queues.txt`, `rabbitmq/one-job-through-all-services.txt` | `state` | Ioana |
| [ ] | RabbitMQ management UI (queues with message rates) | `rabbitmq/management-ui.png` | manual, `make up-dev` | Ioana |
| [ ] | Raw measurement and report in Garage, no CSV in `reports` | `storage/buckets.txt`, `storage/raw-measurement.txt`, `storage/report-object.txt` | `state` | Sebastian, Ioana |
| [ ] | Job and measurement state in Redis, append-only, no analysis copy in the job | `redis/state.txt` | `state` | Oliver |
| [ ] | Durability: job, measurement and report survive a Redis restart and `down`/`up` | `redis/durability.txt` | `drills` | Oliver |
| [ ] | Two analytics replicas share the work | `compose/replicas.txt` | `drills` | Attila |
| [ ] | Unit tests and end-to-end tests pass | `tests/unit.txt`, `tests/e2e.txt` | `tests` | everyone |

## Kubernetes

| Done | Requirement | File | Section | Owner |
|---|---|---|---|---|
| [ ] | Deploy | `k8s/apply.txt` | `k8s-apply` | Oliver |
| [ ] | Pods, deployments, services, PVCs; 2 replicas; `Recreate` for the stateful ones | `k8s/get.txt` | `k8s` | Oliver |
| [ ] | Gateway reachable via port-forward and NodePort | `k8s/health.txt` | `k8s` | Oliver |
| [ ] | Workflow B end to end on the cluster | `k8s/workflow-b.txt` | `k8s` | Oliver |
| [ ] | Ping script against the cluster | `k8s/simulator.txt` | `k8s` | Oliver |
| [ ] | Both replicas of gateway and analytics take work; consumer logs | `k8s/replica-logs.txt` | `k8s` | Oliver |
| [ ] | Pods and PVCs in the dashboard or `kubectl` (optional screenshot) | `k8s/*.png` | manual | Oliver |
