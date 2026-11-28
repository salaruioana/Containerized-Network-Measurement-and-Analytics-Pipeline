# Assignment 2: Starting Template

The full assignment is on the course website. Read [`CONTRACT.md`](CONTRACT.md) first. You cannot
change it.

## Getting Started

We recommend [uv](https://docs.astral.sh/uv/pip/environments/). It is faster than pip and common
in industry. Plain `pip` and any other virtual environment also work.

```bash
cp .env.example .env
uv venv && source .venv/bin/activate
uv pip install -r services/requirements-dev.txt

cd services
pytest
```

`pytest` is red on purpose. `services/tests/test_qos.py` is the specification for the analytics.
Make it green, and delete the test classes for the functions you do not implement.

`services/aic_common/contract.py` holds the names the contract fixes: event types and sources,
buckets, job statuses, Redis key prefixes and the result fields. Everything else in `services/` is
yours to write.

### Install Knative and Run the API

```bash
minikube start --cpus 4 --memory 6g --driver docker
./scripts/install-knative.sh          # Serving, Kourier, Eventing, broker, pinned versions
./scripts/build-and-load.sh           # builds dev.local/<service>:dev and loads them
```

The measurement API also runs on its own, without Knative, because nothing in the template needs
the broker yet:

```bash
cd services && uvicorn measurement_api.main:app --port 8080
curl -s localhost:8080/health         # {"status":"UP","service":"measurement-api"}
```

Inside the cluster, reach it through Kourier and always send the Host header:

```bash
kubectl port-forward -n kourier-system svc/kourier 8090:80
curl http://127.0.0.1:8090/health -H "Host: measurement-api.default.example.com"
```

### Send Traffic

The simulator sends pings between simulated hosts to the measurement API. Configure the hosts, the
rounds, the latency range, `analyze`, and the Host header in `scripts/simulator.yaml`. Make sure
the Kourier port-forward is running first so `http://127.0.0.1:8090` is reachable:

```bash
# Terminal 1: forward Kourier to localhost:8090
kubectl port-forward -n kourier-system svc/kourier 8090:80

# Terminal 2: install dependency and run Workflow A (analyze: false in scripts/simulator.yaml)
uv pip install -r scripts/requirements.txt
python3 scripts/measurement_simulator.py

# Workflow B: set `analyze: true` in scripts/simulator.yaml (or pass a copy with --config)
python3 scripts/measurement_simulator.py --config scripts/simulator.yaml

# Check a submitted job or report
curl http://127.0.0.1:8090/jobs/<job_id> -H "Host: measurement-api.default.example.com"
```

### Run the Public API Tests

```bash
cd tests
uv pip install -r requirements.txt
API_BASE_URL=http://127.0.0.1:8090 API_HOST_HEADER=measurement-api.default.example.com pytest
```

This suite is a subset. Grading runs more tests against the same contract.

## Deployment

`knative/` and `k8s/` hold one empty file per resource: the broker, the triggers, the 4 Knative
Services, Garage and Redis. See [`knative/README.md`](knative/README.md).
