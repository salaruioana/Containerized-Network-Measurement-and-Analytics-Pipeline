# Platform and Deployment

*Owner: Oliver Klager. Manifests: `k8s/config.yaml`, `k8s/garage.yaml`, `k8s/redis.yaml`, `knative/broker.yaml`, `knative/triggers.yaml`. Scripts: `Makefile`, `scripts/install-knative.sh`, `scripts/build-and-load.sh`. Conventions: `knative/README.md`. Tests: `tests/test_workflows.py`. Evidence: `evidence/deployment.md`.*

## Role

The platform is everything the five services run on: the Minikube cluster, Knative Serving and
Eventing, the two backing stores, the Broker and its Triggers, the configuration, and the one
command that brings it all up. It holds no application logic. Everything runs in the namespace
`default`.

## Cluster and Knative

Minikube runs with the Docker driver, 4 CPUs and 6 GB (`make cluster`). `scripts/install-knative.sh`
installs pinned versions so every machine gets the same cluster:

| Component | Version | Role |
|---|---|---|
| Knative Serving | v1.22.1 | Runs the five services as Knative Services, scales them to zero and back |
| Kourier | v1.22.1 | Ingress for Serving; routes by the `Host` header |
| Knative Eventing | v1.22.2 | Broker, Triggers and the InMemoryChannel behind them |

The script makes Kourier the default ingress and sets the domain to `example.com`. Without DNS, a
client reaches the API through `kubectl port-forward -n kourier-system svc/kourier 8090:80` with the
header `Host: measurement-api.default.example.com`. Two races on a fresh cluster are handled by
retries: the Serving webhook refuses config patches for a few seconds after its pod is Ready, and
`kubectl wait --all` fails while a Deployment has not yet created its pods.

## Configuration

The services read their configuration from the environment only, with the variable names of
`.env.example`. `k8s/config.yaml` holds the demo values in three objects:

| Object | Kind | Keys | Used by |
|---|---|---|---|
| `pipeline-config` | ConfigMap | `S3_ENDPOINT`, `S3_REGION`, `REDIS_HOST`, `REDIS_PORT`, `BROKER_URL`, `LOG_LEVEL` | all five services |
| `pipeline-secrets` | Secret | `S3_ACCESS_KEY`, `S3_SECRET_KEY` | all five services, Garage |
| `garage-secrets` | Secret | `GARAGE_RPC_SECRET`, `GARAGE_ADMIN_TOKEN` | Garage, its bootstrap Job |

Every Knative Service loads the first two with `envFrom`. No endpoint or key is hardcoded, so the
graded cluster can inject its own values.

## Garage

Garage v2.3.0 is a plain Deployment with one replica and two `ReadWriteOnce` PVCs, `garage-meta`
(1 Gi) and `garage-data` (2 Gi). Its `garage.toml` comes from a ConfigMap. `s3_region` is `garage`,
equal to `S3_REGION`, because a request signed for any other region is rejected. The secrets come
from the environment, not from the file.

- `garage server --single-node --default-access-key` applies a single-node layout and imports the
  shared key from `S3_ACCESS_KEY` and `S3_SECRET_KEY` on startup. No manual `garage layout` step is
  needed.
- The Job `garage-init` creates the buckets `measurements` and `reports` through Garage's admin API
  and grants the shared key read, write and owner rights on both. It uses the admin API rather than
  S3 `CreateBucket`, because only the admin API gives a bucket a global alias. A bucket created
  through S3 has only a key-local alias and does not appear by name in `garage bucket list`. The
  script uses the Python standard library only, so a stock `python:3.12-slim` image runs it
  without a sixth image. It is idempotent: an existing bucket is reused.
- The Service `garage` exposes 3900 (S3) and 3903 (admin), as `S3_ENDPOINT` expects.

## Redis

Redis 8.2 is a plain Deployment with one replica and the `ReadWriteOnce` PVC `redis-data`. It runs
with `--appendonly yes`: every write is appended to a file on the volume and synced to disk every
second, and Redis replays the file when it starts.

Both stores use the update strategy `Recreate`. A rolling update would start the new pod while the
old one still holds the volume. `Recreate` stops the old pod first, so the new one can mount the
volume and only one process writes to it.

## Broker and Triggers

The Broker `default` is an `MTChannelBasedBroker` on an InMemoryChannel. Its delivery spec retries a
non-2xx answer 5 times with exponential backoff from 0.5 s, that is after 0.5, 1, 2, 4 and 8 s. That
retry is the at-least-once delivery the functions rely on when they answer `503` for a transient
error. The InMemoryChannel keeps events in memory only and does not keep their order, so every
handler is idempotent.

There is one Trigger per consumer. Each filter compares the `type` attribute byte for byte, with the
strings from `aic_common.contract.EventTypes`. A mistyped type still gets `202` from the Broker and
reaches nobody.

| Trigger | Filter `type` | Subscriber |
|---|---|---|
| `storage-function` | `measurement.created` | `storage-function` |
| `analytics-function` | `measurement.analysis.requested` | `analytics-function` |
| `report-function` | `analysis.completed` | `report-function` |
| `error-logger-function` | `measurement.failed` | `error-logger-function` |

The error logger is the optional consumer of `measurement.failed` that the assignment allows. It only
logs failures, and no other service depends on it.

## Knative Services and Images

All five services share one skeleton (`knative/README.md`): the image `dev.local/<service>:dev`
with `imagePullPolicy: Never`, configuration from `pipeline-config` and `pipeline-secrets`, and
`autoscaling.knative.dev/min-scale: "0"`, so every service scales to zero when idle. The four functions
carry the label `networking.knative.dev/visibility: cluster-local`, so only the Broker reaches them.
The measurement API has no such label and is the only public service.

Each service has its own `Dockerfile` and `requirements.txt` in `services/<service>/`. The build
context is `services/`, so every image contains the shared package `aic_common`.
`scripts/build-and-load.sh` builds the five images and loads them with `minikube image load`; no
registry is involved. The `dev.local/` prefix matters: Knative normally resolves an image tag to a
digest against a registry before the pod starts, which fails for an image that exists only in
Minikube. Knative skips that resolution for `dev.local/`.

## One Command: `make up`

`make up` applies everything in an order where each step finds what it needs:

1. Knative Serving, Kourier and Eventing (`scripts/install-knative.sh`).
2. `k8s/`: configuration, Garage and Redis. It waits for both rollouts and for `garage-init`, so
   the buckets exist before a function starts.
3. The Broker, waited for until Ready, so the first emit has somewhere to go.
4. The five images (`scripts/build-and-load.sh`).
5. The five Knative Services, waited for until Ready.
6. The Triggers last, because a Trigger becomes Ready only once its subscriber exists.

On a fresh cluster this took 4 min 37 s and passed every wait at the first attempt. `make down`
removes the application and its data and leaves Knative installed. `make test` runs the unit tests,
the black-box API suite and the Bruno collection, opening its own Kourier port-forward for the
last two.

## Cold Starts and the Emit Timeout

The InMemoryChannel answers the Broker only after the subscriber has answered, and a subscriber
answers only after its own emit was accepted. So when the API emits the first event of
Workflow B, its HTTP call to the Broker returns only once the storage function has stored the
measurement and its own emit has passed through analytics and report. While everything is warm,
this costs milliseconds (a Workflow B `POST` takes about 75 ms). After scale-to-zero the emit
waits for the cold starts of storage, analytics and report in a row, and the `POST` adds the API's
own.

With the original emit timeout of 5 s, the first Workflow B after scale-to-zero failed: the API
gave up, rolled the job back and answered `503`, although storage had already received the event.
A raw object and its `meas:` hash were left behind without a job. Answering the producer before
delivery is no solution: it breaks the rule that a function answers 2xx only after its outgoing
event was accepted, and Knative documents that mode as losing events. We raised the emit timeout in
`aic_common/events.py` to 30 s instead. A Workflow B `POST` with every service at zero now answers
`202` in about 9 s.

## Verification Summary

- **Deployment evidence (`evidence/deployment.md`):** `make up` on a fresh cluster; all Knative
  Services, the Broker and the Triggers Ready; every pod Running; all three PVCs Bound; both buckets
  with global aliases; Redis with `appendonly yes`; and the persistence check, in which a job, its
  measurement metadata, its report and both objects were unchanged after deleting the Redis and Garage
  pods.
- **Black-box suite (`tests/`):** the 6 tests of the template plus 25 of ours (Workflows B and C
  with the expected numbers, report as JSON and CSV, `400` and `404` cases, one `measurement.failed`
  event to the error logger). It speaks HTTP only, through Kourier and, for the error logger, the
  Broker ingress. 31 of 31 passed on the cluster, also when started with every service at zero.
- **`make test`:** green on the fresh cluster: 178 unit tests, 31 black-box tests and the 11
  requests of the Bruno collection.
