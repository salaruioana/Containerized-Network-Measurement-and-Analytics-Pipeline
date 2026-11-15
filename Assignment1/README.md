# Containerized Network Measurement and Analytics Pipeline

Four Python services (API gateway, storage, QoS analytics, report) connected by RabbitMQ, with
job state in Redis and raw measurements and reports in Garage (S3). The fixed interface is in
[`CONTRACT.md`](CONTRACT.md), the architecture in [`documentation`](documentation/ARCHITECTURE.md).

| Document | Content |
|---|---|
| [`report.pdf`](report.pdf) | The report: system, decisions, tests and evidence (max. 10 pages); source in [`documentation/report/report.md`](documentation/report/report.md), rebuilt with `documentation/report/build_report.py` |
| [`documentation/PROJECT_DESCRIPTION.md`](documentation/PROJECT_DESCRIPTION.md) | Plain-language overview: components, how they interact, why, and how each part can be tested by hand |
| [`documentation/FRESH_CLONE_TEST.md`](documentation/FRESH_CLONE_TEST.md) | Step-by-step check from a fresh clone on Docker Compose and Minikube, with expected output |
| [`documentation/ARCHITECTURE.md`](documentation/ARCHITECTURE.md) | Components, message flow, who writes which state |
| [`documentation/INTERFACES.md`](documentation/INTERFACES.md) | Our design: validation, messages, Redis keys, object keys, ack rules |
| [`evidence/`](evidence/README.md) | Command outputs and screenshots behind the report, with a checklist |
| [`documentation/AI_USAGE.md`](documentation/AI_USAGE.md) | How we used AI in this exercise |

## Run with Docker Compose

```bash
docker compose up --build          # or: make up (detached)
curl -s localhost:8080/health
```

No `.env` is needed: the Compose file falls back to the demo values of `.env.example`. To use
other values, `cp .env.example .env` and edit `.env`; it takes precedence over the defaults.

A step-by-step check from a fresh clone (Compose and Minikube) is in
[`documentation/FRESH_CLONE_TEST.md`](documentation/FRESH_CLONE_TEST.md).

| Container | Role | Port |
|---|---|---|
| `api-gateway` | the only HTTP service | `8080` |
| `storage-service`, `analytics-service`, `report-service` | queue consumers | none |
| `rabbitmq` | message broker | internal |
| `redis` | job state and measurement metadata, append-only | internal |
| `garage` | S3 object store, single-node mode, imports the shared S3 key from the environment | internal |
| `garage-init` | one-shot: creates the buckets `measurements`, `reports` and `errors` (reserved, unused) | none |

- Redis, Garage and RabbitMQ use named volumes. `docker compose down` keeps all data;
  `docker compose down -v` (`make reset`) deletes it.
- Credentials are applied when a volume is first created. After changing them in `.env`, run
  `docker compose down -v`.
- Scale a consumer: `docker compose up -d --scale analytics-service=2`.

**Development overlay.** `make up-dev` (`docker compose -f docker-compose.yml -f docker-compose.dev.yml up --build -d`)
also publishes RabbitMQ (`5672`, management UI on `http://localhost:15672`), Redis (`6379`)
and Garage S3 (`3900`) on localhost, so a service can run on the host while you work on it:

```bash
docker compose stop storage-service
[ -f .env ] || cp .env.example .env    # the host shell needs the values in a file
cd services && set -a && . ../.env && set +a
RABBITMQ_HOST=localhost REDIS_HOST=localhost S3_ENDPOINT=http://localhost:3900 python -m storage_service.main
```

## Environment

Every service reads its configuration from these variables. Compose takes them from `.env` if
it exists and otherwise uses the demo defaults written in `docker-compose.yml` (the same values
as `.env.example`); Kubernetes takes them from `k8s/manifests/05-config.yaml` and `06-secret.yaml`.

| Variable | Compose value |
|---|---|
| `RABBITMQ_HOST`, `RABBITMQ_PORT` | `rabbitmq`, `5672` |
| `RABBITMQ_USER`, `RABBITMQ_PASSWORD` | from `.env`, default `aic` / demo password |
| `REDIS_HOST`, `REDIS_PORT` | `redis`, `6379` |
| `S3_ENDPOINT`, `S3_REGION` | `http://garage:3900`, `garage` |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | from `.env`, default demo key |
| `LOG_LEVEL` | `INFO` |

S3 client: `boto3.client("s3", endpoint_url=S3_ENDPOINT, region_name=S3_REGION, aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY)`.
The buckets exist before the services start; services never create buckets. RabbitMQ starts
empty; the services declare the queues they use.

## Tests

```bash
cd services && pytest                                   # unit tests, no stack needed (make test)
cd tests && API_BASE_URL=http://localhost:8080 pytest   # end-to-end tests against the stack (make test-api)
python3 scripts/measurement_simulator.py                # ping simulator (make simulate)
```

- `services/tests/`: unit tests per service with fakes (`fakeredis`, `moto`, mocked channels).
- `tests/test_health_and_workflow_a.py`: the public suite from the template.
- `tests/test_workflows.py`: Workflows B and C with the assignment's numbers, report as JSON and
  CSV, a second analysis of the same measurement, Workflow A with analysis fields, 400 and 404.
  Install the test dependencies first: `pip install -r tests/requirements.txt`.

Manual requests: open `bruno/` as a Bruno collection.

## Run on Kubernetes (Minikube)

```bash
minikube start
make k8s-images                            # docker compose build + minikube image load
kubectl apply -f k8s/manifests/
kubectl get pods,deployments,services,pvc,jobs -n aic
kubectl port-forward -n aic svc/api-gateway 18080:8080
curl -s http://127.0.0.1:18080/health
```

- Namespace `aic`. The gateway is also on NodePort `30080` (`http://$(minikube ip):30080`).
- `api-gateway` and `analytics-service` run 2 replicas; storage and report run 1.
- Redis, Garage and RabbitMQ use PVCs with the `Recreate` strategy, so a rollout never mounts a
  `ReadWriteOnce` volume twice. The `garage-init` Job creates the buckets.
- After rebuilding images: `make k8s-images k8s-restart`. Remove everything, data included:
  `kubectl delete namespace aic`.

## Windows (PowerShell)

The Makefile works with GNU Make on Windows. Commands in this README are written for bash; in
PowerShell use `curl.exe` instead of `curl`, `Select-String` instead of `grep`, and a pipe instead
of `<`, e.g. `Get-Content scripts/list_buckets.py | kubectl exec -i -n aic deploy/api-gateway -- python -`.

## Evidence

The checklist for the report is in [`evidence/README.md`](evidence/README.md). Most files are
produced by `scripts/collect_evidence.sh` (bash: Linux, macOS, WSL or Git Bash), which writes
each command followed by its output:

```bash
make reset                                       # start from empty volumes
bash scripts/collect_evidence.sh compose         # up, api, state, drills (stops and starts containers)
bash scripts/collect_evidence.sh tests           # unit and end-to-end test runs
bash scripts/collect_evidence.sh k8s-apply       # after `make k8s-images`
bash scripts/collect_evidence.sh k8s             # with `make k8s-forward` running in another terminal
```

## Contributing

- Unit tests live in `services/tests/` and must pass (`cd services && pytest`); end-to-end tests
  live in `tests/` and run against a running stack.
- Shared names (queues, buckets, statuses, id prefixes) come from `aic_common.contract`; shared
  formats are documented in `documentation/INTERFACES.md` and changed there first.
- Blockers are reported as a comment on the issue and in the group chat.
- Line endings are LF for every text file (`.gitattributes`); shell scripts would not run with CRLF.
