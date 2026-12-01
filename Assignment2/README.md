# Assignment 2: Network Measurement Pipeline on Knative (Group 05)

A measurement API and four functions on Knative, connected only by CloudEvents through a Knative
Broker. Job state and measurement metadata are in Redis; raw measurements and reports are in Garage.
[`CONTRACT.md`](CONTRACT.md) fixes the endpoints, events, statuses and results. The report is
[`report.pdf`](report.pdf); its sources and build script are in [`docs/report/`](docs/report/README.md).

```
client -> measurement-api -> broker -- measurement.created ------------> storage-function
                                    -- measurement.analysis.requested -> analytics-function
                                    -- analysis.completed ------------->  report-function
                                    -- measurement.failed ------------->  error-logger-function
```

## Prerequisites

- Docker, [Minikube](https://minikube.sigs.k8s.io/) and `kubectl`.
- Python 3.12 for the tests and the simulator.
- Node.js for the Bruno run (`npx`).
- `bash` and `make`. On Windows, use Git Bash: the Makefile and the scripts need it.
- In Git Bash, set `MSYS_NO_PATHCONV=1` for `kubectl exec … -- /garage …`. Otherwise Git Bash
  rewrites the path `/garage` to `C:/Program Files/Git/garage`.

## Start

From this directory, on a fresh cluster:

```bash
make cluster     # minikube start --driver=docker --cpus=4 --memory=6g
make up          # the whole application, about 5 minutes on a fresh cluster
```

`MINIKUBE_PROFILE=<name>` selects another Minikube profile for both targets. `make up` applies
everything in this order, and each step waits for the one before:

| Step | What | Why this order |
|---|---|---|
| 1 | `scripts/install-knative.sh`: Knative Serving v1.22.1, Kourier v1.22.1, Eventing v1.22.2 with the InMemoryChannel and the MT channel broker | Everything else is a Knative resource or runs on one |
| 2 | `kubectl apply -f k8s/`: ConfigMap and Secrets, Garage, Redis, the bucket Job `garage-init`, then wait for both rollouts and the Job | The functions need both stores and both buckets on their first request |
| 3 | `knative/broker.yaml`, then wait for the Broker | The services emit to it from their first request |
| 4 | `scripts/build-and-load.sh`: builds the five `dev.local/<service>:dev` images and loads them into Minikube | The Knative Services use them with `imagePullPolicy: Never` |
| 5 | The five Knative Services in `knative/`, then wait until all are Ready | A Trigger needs its subscriber |
| 6 | `knative/triggers.yaml`, then wait for the Triggers, and print `kubectl get ksvc,broker,trigger` | Last, so every Trigger finds its service |

`make down` removes the application and its data. Knative stays installed, so the next `make up`
takes about a minute. Details of every resource are in
[`knative/README.md`](knative/README.md) and [`docs/deployment-section.md`](docs/deployment-section.md).

### Reach the API

Kourier routes by hostname, so every request needs the `Host` header of the service:

```bash
kubectl port-forward -n kourier-system svc/kourier 8090:80     # leave it running
curl http://127.0.0.1:8090/health -H "Host: measurement-api.default.example.com"
# {"status":"UP","service":"measurement-api"}
```

Without the header the answer is 404, even when the service is healthy. All services scale to zero
when idle, so the first request after a pause takes a few seconds.

## Run the Tests

One virtual environment covers the unit tests and the black-box suite:

```bash
python -m venv .venv
source .venv/bin/activate          # Git Bash on Windows: source .venv/Scripts/activate
pip install -r services/requirements-dev.txt -r tests/requirements.txt
```

| Command | Runs | Needs |
|---|---|---|
| `make test-unit` | The unit tests of all services (`services/tests/`), with `fakeredis` and `moto` instead of Redis and Garage | Nothing running |
| `make test-api` | The black-box suite (`tests/`): the template's public tests plus ours for Workflows B and C, the report as JSON and CSV, the 400 and 404 cases, and a `measurement.failed` event through the Broker to the error logger | `make up` |
| `make test-bruno` | The Bruno collection (`bruno/`) with the **Port-forward** environment | `make up`, Node.js |
| `make test` | All three | `make up`, Node.js |

`make test-api` and `make test-bruno` open their own Kourier port-forward on 8090 and close it
afterwards; `make test-api` also forwards the Broker ingress to 8081. Without `make`, from this
directory (with both port-forwards running for the black-box suite):

```bash
(cd services && pytest)                                 # unit tests
(cd services && pytest tests/test_qos.py -k jitter)     # one file, tests matching a name

(cd tests && API_BASE_URL=http://127.0.0.1:8090 \
  API_HOST_HEADER=measurement-api.default.example.com \
  BROKER_INGRESS_URL=http://127.0.0.1:8081/default/default pytest)   # without it, the error logger test is skipped

(cd bruno && npx --yes @usebruno/cli run --env "Port-forward")
```

The Bruno collection can also be opened in the Bruno app. [`bruno/README.md`](bruno/README.md)
explains each request.

## Send Traffic

The simulator plays the network hosts and sends their pings to the API. Hosts, rounds, latency
range, `analyze` and the `Host` header are set in `scripts/simulator.yaml`.

```bash
kubectl port-forward -n kourier-system svc/kourier 8090:80     # terminal 1
pip install -r scripts/requirements.txt                        # terminal 2
python scripts/measurement_simulator.py                        # analyze: false -> Workflow A
python scripts/measurement_simulator.py --config <copy with analyze: true>   # Workflow B
curl http://127.0.0.1:8090/jobs/<job_id> -H "Host: measurement-api.default.example.com"
```

## Reproduce the Test Sections

Each test section of the report has one evidence file. It holds every command as it was run, with
its output and a short explanation. Run them against a cluster after `make up`.

| Section | Evidence | Main commands |
|---|---|---|
| Deployment | [`evidence/deployment.md`](evidence/deployment.md) | `make up` on a fresh cluster; `kubectl get ksvc,broker,trigger`, `kubectl get pods`, `kubectl get pvc`; persistence check: `kubectl delete pod -l 'app in (redis,garage)'`, then the same reads again |
| Workflows A–C | [`evidence/workflows.md`](evidence/workflows.md), part 1 of [`evidence/raw-object-evidence.md`](evidence/raw-object-evidence.md) | `make test-api`; the three `POST`s with `curl`, then `GET /jobs/<job_id>` until `completed`, and `GET /reports/<report_id>` with and without `?format=csv` |
| Eventing trace | [`evidence/eventing-trace.md`](evidence/eventing-trace.md) | One Workflow B request, then `kubectl logs -l serving.knative.dev/service=<function> -c user-container \| grep <job_id>` for the storage, analytics and report functions |
| Garage and Redis | [`evidence/garage-and-redis.md`](evidence/garage-and-redis.md) | `MSYS_NO_PATHCONV=1 kubectl exec deploy/garage -- /garage bucket list`; an object download through `kubectl port-forward svc/garage 3900:3900`; `kubectl exec deploy/redis -- redis-cli KEYS 'job:*'` and `HGETALL` |
| Idempotency | [`evidence/idempotency.md`](evidence/idempotency.md), part 2 of [`evidence/raw-object-evidence.md`](evidence/raw-object-evidence.md) | The same CloudEvent sent twice to the Broker through `kubectl port-forward -n knative-eventing svc/broker-ingress`, with `scripts/replay_event.py`, then one object and one report per measurement |
| Scale-to-zero and cold start | [`evidence/scale-to-zero.md`](evidence/scale-to-zero.md) | `kubectl get pods -w` until the function pods are gone (60–90 s idle), then `curl -w '%{time_total}'` on `/health` cold and warm, and one Workflow B from zero |

## Repository Layout

| Path | Content |
|---|---|
| `services/<service>/` | One package, `Dockerfile` and `requirements.txt` per service; the build context is `services/` |
| `services/aic_common/` | Shared code: contract names, CloudEvents, Redis state, Garage storage |
| `services/tests/` | Unit tests |
| `tests/` | Black-box API suite |
| `bruno/` | Bruno collection |
| `k8s/` | ConfigMap, Secrets, Garage, Redis |
| `knative/` | Broker, Triggers, one Knative Service per service, platform conventions |
| `scripts/` | Knative install, image build and load, simulator, event replay |
| `docs/` | Contract decisions, component sections, report |
| `evidence/` | Evidence for the six test sections |
