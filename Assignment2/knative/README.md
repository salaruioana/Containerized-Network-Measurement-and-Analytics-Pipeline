# Knative and Kubernetes resources

`knative/` holds the Knative Serving and Eventing resources, `k8s/` the configuration and the
two plain Deployments that back them. `make up` applies all of them; see the main
[`README.md`](../README.md).

Apply order: `k8s/` first, so Garage and Redis answer before a function starts, then the
broker, then the services, then the triggers.

Build and load the images before you apply a service:

```bash
docker build -f services/measurement_api/Dockerfile -t dev.local/measurement-api:dev ./services
minikube image load dev.local/measurement-api:dev
```

Knative may resolve an ordinary local tag against a registry even with
`imagePullPolicy: Never`, which leaves the revision in `RevisionMissing`. The `dev.local/`
prefix plus `minikube image load` avoids it.

## Platform conventions

Everything runs in the namespace `default`. A change to this section goes through review by every
owner it affects.

### Configuration

The code reads its configuration from the environment only. The variable names are the ones in
`.env.example`; the graded cluster injects other values, so no endpoint or key is hardcoded.

| Object | Kind | Keys | Used by |
|---|---|---|---|
| `pipeline-config` | ConfigMap | `S3_ENDPOINT`, `S3_REGION`, `REDIS_HOST`, `REDIS_PORT`, `BROKER_URL`, `LOG_LEVEL` | all five services |
| `pipeline-secrets` | Secret | `S3_ACCESS_KEY`, `S3_SECRET_KEY` | all five services, Garage |
| `garage-secrets` | Secret | `GARAGE_RPC_SECRET`, `GARAGE_ADMIN_TOKEN` | Garage only |

All three live in `k8s/config.yaml` and hold the demo values of `.env.example`.

### Fixed names

| Service | Manifest | Image | Visibility |
|---|---|---|---|
| `measurement-api` | `knative/measurement-api.yaml` | `dev.local/measurement-api:dev` | public |
| `storage-function` | `knative/storage-function.yaml` | `dev.local/storage-function:dev` | cluster-local |
| `analytics-function` | `knative/analytics-function.yaml` | `dev.local/analytics-function:dev` | cluster-local |
| `report-function` | `knative/report-function.yaml` | `dev.local/report-function:dev` | cluster-local |
| `error-logger-function` | `knative/error-logger-function.yaml` | `dev.local/error-logger-function:dev` | cluster-local |

The error logger is the optional consumer of `measurement.failed` that the assignment allows: it
only logs the failure, and no other service depends on it.

The Triggers and the `Host` header depend on these names. Backing services are `redis:6379` and
`garage:3900`.

### Images

Every service has its own `Dockerfile` and `requirements.txt` in `services/<service>/`, for example
`services/storage_function/`. `services/measurement_api/` is the pattern: copy both files and
replace the package name. Each `requirements.txt` pins `cloudevents>=1.10,<2`, and each service
has a `-r <service>/requirements.txt` line in `services/requirements-dev.txt`.

The build context is `services/`, so every image can copy `aic_common`.
`scripts/build-and-load.sh` builds and loads all five.

### Knative Service skeleton

Copy it and replace `<service>`. The measurement API drops the `labels` block, which makes it public.

```yaml
apiVersion: serving.knative.dev/v1
kind: Service
metadata:
  name: <service>
  namespace: default
  labels:
    # Private: reachable only inside the cluster, so only the broker calls it.
    networking.knative.dev/visibility: cluster-local
spec:
  template:
    metadata:
      annotations:
        autoscaling.knative.dev/min-scale: "0"
    spec:
      containers:
        - image: dev.local/<service>:dev
          # The image is loaded into Minikube, not pulled.
          imagePullPolicy: Never
          envFrom:
            - configMapRef:
                name: pipeline-config
            - secretRef:
                name: pipeline-secrets
```

No `ports` and no `PORT` entry: Knative sets `PORT` and the images listen on it.

### Makefile targets

| Target | Does |
|---|---|
| `make up` | Installs Knative, applies `k8s/`, the broker, builds and loads the images, applies the services and the triggers |
| `make test` | Unit tests, the public API suite, the Bruno collection |
| `make down` | Removes the application from the cluster |
