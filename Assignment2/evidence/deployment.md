# Test Section: Deployment (`#190`)

Collected on Nov 28, 2026 on a new Minikube profile `a2-fresh` (Docker driver, 4 CPUs, 6 GB) from
commit `4a12312`. Each item has a **Command**, its **Output** and a short **Explanation**. Outputs
are shortened with `…` and otherwise unedited. The full output of `make up`, including the image
builds, is in `evidence/deployment-make-up.txt`.

---

## 1. One Command on a Fresh Cluster

**Command:**

```bash
MINIKUBE_PROFILE=a2-fresh make cluster     # minikube start, 4 CPUs, 6 GB
MINIKUBE_PROFILE=a2-fresh make up
```

**Output:**

```text
$ MINIKUBE_PROFILE=a2-fresh make cluster   # 2026-11-28T16:27:45Z
minikube start -p a2-fresh --driver=docker --cpus=4 --memory=6g
* [a2-fresh] minikube v1.39.0 on Microsoft Windows 11 Home 26H2
…
* Done! kubectl is now configured to use "a2-fresh" cluster and "default" namespace by default
real	0m50.594s

$ MINIKUBE_PROFILE=a2-fresh make up   # 2026-11-28T16:28:36Z
bash scripts/install-knative.sh
==> Installing Knative Serving knative-v1.22.1
…
==> Installing Kourier knative-v1.22.1 and making it the default ingress
…
==> Setting service domain to example.com (Host-header routing, no DNS needed)
==> Installing Knative Eventing knative-v1.22.2
…
==> Done. Verify with:
    kubectl get pods -A | grep -E 'knative|kourier'
kubectl apply -f k8s/
configmap/pipeline-config created
secret/pipeline-secrets created
secret/garage-secrets created
persistentvolumeclaim/garage-meta created
persistentvolumeclaim/garage-data created
configmap/garage-config created
deployment.apps/garage created
service/garage created
configmap/garage-init created
job.batch/garage-init created
persistentvolumeclaim/redis-data created
deployment.apps/redis created
service/redis created
kubectl rollout status deployment/redis --timeout=180s
Waiting for deployment "redis" rollout to finish: 0 of 1 updated replicas are available...
deployment "redis" successfully rolled out
kubectl rollout status deployment/garage --timeout=180s
deployment "garage" successfully rolled out
kubectl wait --for=condition=complete job/garage-init --timeout=180s
job.batch/garage-init condition met
kubectl apply -f knative/broker.yaml
broker.eventing.knative.dev/default created
kubectl wait --for=condition=Ready broker/default --timeout=180s
broker.eventing.knative.dev/default condition met
bash scripts/build-and-load.sh
==> Building dev.local/measurement-api:dev
…
==> Loading dev.local/error-logger-function:dev into minikube profile a2-fresh
==> Loaded images:
dev.local/storage-function:dev
dev.local/report-function:dev
dev.local/measurement-api:dev
dev.local/error-logger-function:dev
dev.local/analytics-function:dev
kubectl apply -f knative/measurement-api.yaml -f knative/storage-function.yaml -f knative/analytics-function.yaml -f knative/report-function.yaml -f knative/error-logger-function.yaml
…
service.serving.knative.dev/measurement-api created
service.serving.knative.dev/storage-function created
service.serving.knative.dev/analytics-function created
service.serving.knative.dev/report-function created
service.serving.knative.dev/error-logger-function created
kubectl wait --for=condition=Ready ksvc --all --timeout=300s
service.serving.knative.dev/analytics-function condition met
service.serving.knative.dev/error-logger-function condition met
service.serving.knative.dev/measurement-api condition met
service.serving.knative.dev/report-function condition met
service.serving.knative.dev/storage-function condition met
kubectl apply -f knative/triggers.yaml
trigger.eventing.knative.dev/storage-function created
trigger.eventing.knative.dev/analytics-function created
trigger.eventing.knative.dev/report-function created
trigger.eventing.knative.dev/error-logger-function created
kubectl wait --for=condition=Ready trigger --all --timeout=180s
trigger.eventing.knative.dev/analytics-function condition met
trigger.eventing.knative.dev/error-logger-function condition met
trigger.eventing.knative.dev/report-function condition met
trigger.eventing.knative.dev/storage-function condition met
kubectl get ksvc,broker,trigger
…
real	4m36.659s
```

**Explanation:** `make up` brings the whole application up on an empty cluster in one command, in
4 min 37 s, without a retry. The order is part of the target: the Knative install first; then Garage
and Redis, waited for until the bucket Job is complete; the Broker; the images; the Knative
Services; and the Triggers last, once their subscribers exist. Every `kubectl wait` passed.

## 2. Knative Services, Broker and Triggers Ready

**Command:**

```bash
kubectl get ksvc,broker,trigger
```

**Output:**

```text
$ kubectl get ksvc,broker,trigger   # 2026-11-28T16:33:27Z
NAME                                                URL                                                      LATESTCREATED                 LATESTREADY                   READY   REASON
service.serving.knative.dev/analytics-function      http://analytics-function.default.svc.cluster.local      analytics-function-00001      analytics-function-00001      True    
service.serving.knative.dev/error-logger-function   http://error-logger-function.default.svc.cluster.local   error-logger-function-00001   error-logger-function-00001   True    
service.serving.knative.dev/measurement-api         http://measurement-api.default.example.com               measurement-api-00001         measurement-api-00001         True    
service.serving.knative.dev/report-function         http://report-function.default.svc.cluster.local         report-function-00001         report-function-00001         True    
service.serving.knative.dev/storage-function        http://storage-function.default.svc.cluster.local        storage-function-00001        storage-function-00001        True    

NAME                                  URL                                                                        AGE     READY   REASON
broker.eventing.knative.dev/default   http://broker-ingress.knative-eventing.svc.cluster.local/default/default   2m24s   True    

NAME                                                 BROKER    SUBSCRIBER_URI                                           AGE   READY   REASON
trigger.eventing.knative.dev/analytics-function      default   http://analytics-function.default.svc.cluster.local      16s   True    
trigger.eventing.knative.dev/error-logger-function   default   http://error-logger-function.default.svc.cluster.local   16s   True    
trigger.eventing.knative.dev/report-function         default   http://report-function.default.svc.cluster.local         16s   True    
trigger.eventing.knative.dev/storage-function        default   http://storage-function.default.svc.cluster.local        16s   True    
```

**Explanation:** all five Knative Services, the Broker and the four Triggers are Ready.
`measurement-api` is the only service with an external URL (`*.default.example.com`, reached
through Kourier with the `Host` header). The four functions are cluster-local
(`*.svc.cluster.local`), so only the Broker reaches them. The Broker URL is the `BROKER_URL` of
`pipeline-config`. There is one Trigger per consumer, including the error logger on
`measurement.failed`.

## 3. Pods

**Command:**

```bash
kubectl get pods -A
```

**Output:**

```text
$ kubectl get pods -A   # 2026-11-28T16:33:26Z
NAMESPACE          NAME                                                      READY   STATUS      RESTARTS   AGE
default            analytics-function-00001-deployment-559bcf944c-h478s      2/2     Running     0          25s
default            error-logger-function-00001-deployment-5965f9c67d-2g2w2   2/2     Running     0          24s
default            garage-5d89699b6b-w9k4t                                   1/1     Running     0          2m39s
default            garage-init-6mz4g                                         0/1     Completed   0          2m39s
default            measurement-api-00001-deployment-6f979fcbd5-pfzjx         2/2     Running     0          26s
default            redis-7696688b9b-xq9bg                                    1/1     Running     0          2m39s
default            report-function-00001-deployment-55f96bf794-wjd59         2/2     Running     0          24s
default            storage-function-00001-deployment-688cb5b569-k5sqw        2/2     Running     0          25s
knative-eventing   eventing-controller-7c789d7cf8-5xdrg                      1/1     Running     0          3m42s
knative-eventing   eventing-webhook-7c85585dc8-rnzq7                         1/1     Running     0          3m42s
knative-eventing   imc-controller-65dd85cd65-hgnpn                           1/1     Running     0          3m40s
knative-eventing   imc-dispatcher-df9c648f4-xvsdt                            1/1     Running     0          3m40s
knative-eventing   job-sink-6bff6c7f59-l5fsh                                 1/1     Running     0          3m42s
knative-eventing   mt-broker-controller-686c4c5c77-swltn                     1/1     Running     0          3m39s
knative-eventing   mt-broker-filter-7c4b96b77-4hr6x                          1/1     Running     0          3m39s
knative-eventing   mt-broker-ingress-766869f764-555qb                        1/1     Running     0          3m39s
knative-eventing   request-reply-0                                           1/1     Running     0          3m42s
knative-serving    activator-8578b4cf86-r2jz9                                1/1     Running     0          4m45s
knative-serving    autoscaler-64d4467dfc-tvmc5                               1/1     Running     0          4m45s
knative-serving    controller-7c778d87f-k6jsl                                1/1     Running     0          4m45s
knative-serving    net-kourier-controller-9cf64b9d7-fkg6w                    1/1     Running     0          4m8s
knative-serving    webhook-6f66866456-x7l2h                                  1/1     Running     0          4m45s
kourier-system     3scale-kourier-gateway-78f5db85b-sn6g4                    1/1     Running     0          4m8s
kube-system        coredns-559f6c778d-pmb6q                                  1/1     Running     0          4m46s
…
```

**Explanation:** every pod is Running with no restart, and the bucket Job `garage-init` has
completed. Each Knative Service pod has two containers: our image (`user-container`) and the
`queue-proxy` that Knative Serving adds for request metrics and scaling. Redis and Garage are plain
Deployments with one container each. Knative Eventing runs the multi-tenant Broker (`mt-broker-*`)
on the in-memory channel (`imc-*`).

## 4. Persistent Volumes and Backing Services

**Command:**

```bash
kubectl get pvc
kubectl get job garage-init
kubectl get deploy redis garage -o custom-columns=NAME:.metadata.name,STRATEGY:.spec.strategy.type,READY:.status.readyReplicas
MSYS_NO_PATHCONV=1 kubectl exec deploy/garage -- /garage bucket list
kubectl exec deploy/redis -- redis-cli CONFIG GET appendonly
```

**Output:**

```text
$ kubectl get pvc   # 2026-11-28T16:33:27Z
NAME          STATUS   VOLUME                                     CAPACITY   ACCESS MODES   STORAGECLASS   VOLUMEATTRIBUTESCLASS   AGE
garage-data   Bound    pvc-0c5efe65-8d14-494e-806f-99c451afd12d   2Gi        RWO            standard       <unset>                 2m40s
garage-meta   Bound    pvc-4f31428d-13d4-4960-a6c2-6b94d08cf9df   1Gi        RWO            standard       <unset>                 2m40s
redis-data    Bound    pvc-63224498-577d-4c33-b1da-8082ebec3b87   1Gi        RWO            standard       <unset>                 2m40s

$ kubectl get job garage-init   # 2026-11-28T16:33:27Z
NAME          STATUS     COMPLETIONS   DURATION   AGE
garage-init   Complete   1/1           14s        2m40s

$ kubectl get deploy redis garage -o custom-columns=NAME:.metadata.name,STRATEGY:.spec.strategy.type,READY:.status.readyReplicas
NAME     STRATEGY   READY
redis    Recreate   1
garage   Recreate   1

$ MSYS_NO_PATHCONV=1 kubectl exec deploy/garage -- /garage bucket list
…
ID                Created     Global aliases  Local aliases
f8e6df824c068a9e  2026-11-28  measurements    
3fdea425b3cc7b45  2026-11-28  reports         

$ kubectl exec deploy/redis -- redis-cli CONFIG GET appendonly
appendonly
yes
```

**Explanation:** Garage keeps its metadata and its data on two PVCs, and Redis keeps its data on one;
all three are Bound. Both Deployments use the `Recreate` strategy, so the old pod releases its
`ReadWriteOnce` volume before the new one mounts it. The bootstrap Job created both buckets through
Garage's admin API, which gives them global aliases. Redis runs with append-only persistence: it
appends every write to a file on `redis-data` and syncs it to disk every second.

## 5. Persistence Check: Restart Redis and Garage

One Workflow B job is read through the API, from Redis and from Garage. Then both pods are deleted
at once, and the same reads are repeated against the new pods.

### 5.1 Before the Restart

**Command:**

```bash
kubectl port-forward -n kourier-system svc/kourier 8090:80 &
kubectl port-forward svc/garage 3900:3900 &
H='Host: measurement-api.default.example.com'
curl -s -X POST http://127.0.0.1:8090/measurements/analyze -H "$H" -H 'Content-Type: application/json' \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,9,45,12],"unit":"ms","timestamp":"2026-01-01T12:00:00Z","analysis":"latency_summary","threshold_ms":30}'
curl -s http://127.0.0.1:8090/jobs/<job_id> -H "$H"
curl -s http://127.0.0.1:8090/measurements/<measurement_id> -H "$H"
curl -s http://127.0.0.1:8090/reports/<report_id> -H "$H"
kubectl exec deploy/redis -- redis-cli HGETALL job:<job_id>
kubectl exec deploy/redis -- redis-cli HGETALL meas:<measurement_id>
cd services && python - <<'EOF'   # ETag, size and time of both objects, straight from Garage
from aic_common import storage
s3 = storage.get_s3_client(endpoint_url="http://127.0.0.1:3900", region_name="garage",
    aws_access_key_id="GKdeadbeefdeadbeefdeadbeefdead",
    aws_secret_access_key="deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
for bucket, key in (("measurements", "h1-h2/<measurement_id>.json"), ("reports", "<report_id>.json")):
    head = s3.head_object(Bucket=bucket, Key=key)
    print(f"{bucket}/{key}  ETag={head['ETag']}  size={head['ContentLength']}  last_modified={head['LastModified']:%Y-%m-%dT%H:%M:%SZ}")
EOF
```

**Output:**

```text
$ curl -s -X POST http://127.0.0.1:8090/measurements/analyze …   # 2026-11-28T16:44:27Z
{"job_id":"job-dc8d15281bb546baa3f43eecfb663ffd","measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","status":"queued"}

$ curl -s http://127.0.0.1:8090/jobs/job-dc8d15281bb546baa3f43eecfb663ffd -H "$H"
{"job_id":"job-dc8d15281bb546baa3f43eecfb663ffd","measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","status":"completed","report_id":"r-af1bc1c9ec934440bcdc8d03ce1370ab","result":{"measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":17.4,"min_latency_ms":9,"max_latency_ms":45,"jitter_ms":18.0,"threshold_ms":30,"anomaly_detected":true,"quality":"critical"}}
$ curl -s http://127.0.0.1:8090/measurements/m-af1bc1c9ec934440bcdc8d03ce1370ab -H "$H"
{"measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","source_host":"h1","target_host":"h2","metric":"latency","timestamp":"2026-01-01T12:00:00Z","object_path":"measurements/h1-h2/m-af1bc1c9ec934440bcdc8d03ce1370ab.json","status":"stored"}
$ curl -s http://127.0.0.1:8090/reports/r-af1bc1c9ec934440bcdc8d03ce1370ab -H "$H"
{"report_id":"r-af1bc1c9ec934440bcdc8d03ce1370ab","job_id":"job-dc8d15281bb546baa3f43eecfb663ffd","measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","measurement_timestamp":"2026-01-01T12:00:00Z","generated_at":"2026-11-28T16:44:27.713236+00:00","result":{…}}
$ kubectl exec deploy/redis -- redis-cli HGETALL job:job-dc8d15281bb546baa3f43eecfb663ffd
measurement_id
m-af1bc1c9ec934440bcdc8d03ce1370ab
status
completed
report_id
r-af1bc1c9ec934440bcdc8d03ce1370ab
$ kubectl exec deploy/redis -- redis-cli HGETALL meas:m-af1bc1c9ec934440bcdc8d03ce1370ab
source_host
h1
target_host
h2
metric
latency
timestamp
2026-01-01T12:00:00Z
object_key
h1-h2/m-af1bc1c9ec934440bcdc8d03ce1370ab.json
object_path
measurements/h1-h2/m-af1bc1c9ec934440bcdc8d03ce1370ab.json
status
stored
$ python - …
measurements/h1-h2/m-af1bc1c9ec934440bcdc8d03ce1370ab.json  ETag="0587be05be82b2fe3118063ad5dae9bc"  size=211  last_modified=2026-11-28T16:44:27Z
reports/r-af1bc1c9ec934440bcdc8d03ce1370ab.json  ETag="d04093baef3d2aa343f668b4018d43ad"  size=539  last_modified=2026-11-28T16:44:27Z
```

**Explanation:** the job has completed, with the expected result (17.4 ms average, anomaly,
`critical`). Its state is spread over both stores: the `job:` and `meas:` hashes in Redis, the raw
measurement in `measurements` and the report in `reports`.

### 5.2 Delete Both Pods

**Command:**

```bash
kubectl get pods -l 'app in (redis,garage)'
kubectl delete pod -l 'app in (redis,garage)'
kubectl rollout status deployment/redis --timeout=120s
kubectl rollout status deployment/garage --timeout=120s
kubectl get pods -l 'app in (redis,garage)'
```

**Output:**

```text
$ kubectl get pods -l 'app in (redis,garage)'   # 2026-11-28T16:44:29Z
NAME                      READY   STATUS    RESTARTS   AGE
garage-5d89699b6b-fjttp   1/1     Running   0          105s
redis-7696688b9b-9zz9k    1/1     Running   0          105s

$ kubectl delete pod -l 'app in (redis,garage)'
pod "garage-5d89699b6b-fjttp" deleted from default namespace
pod "redis-7696688b9b-9zz9k" deleted from default namespace

$ kubectl rollout status deployment/redis --timeout=120s
deployment "redis" successfully rolled out

$ kubectl rollout status deployment/garage --timeout=120s
deployment "garage" successfully rolled out

$ kubectl get pods -l 'app in (redis,garage)'
NAME                      READY   STATUS    RESTARTS   AGE
garage-5d89699b6b-mrkrb   1/1     Running   0          11s
redis-7696688b9b-tngsr    1/1     Running   0          11s
```

**Explanation:** both pods were replaced by new ones (new names, age 11 s), so nothing could survive
in a process's memory. Only the PVCs connect the old pods with the new ones. The 105 s age before
the deletion comes from an earlier collection run, which had restarted both pods once already.

### 5.3 After the Restart

**Command:** the same reads as in 5.1 (port-forward to Garage reopened against the new pod).

**Output:**

```text
$ curl -s http://127.0.0.1:8090/jobs/job-dc8d15281bb546baa3f43eecfb663ffd -H "$H"   # 2026-11-28T16:44:44Z
{"job_id":"job-dc8d15281bb546baa3f43eecfb663ffd","measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","status":"completed","report_id":"r-af1bc1c9ec934440bcdc8d03ce1370ab","result":{"measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":17.4,"min_latency_ms":9,"max_latency_ms":45,"jitter_ms":18.0,"threshold_ms":30,"anomaly_detected":true,"quality":"critical"}}
$ curl -s http://127.0.0.1:8090/measurements/m-af1bc1c9ec934440bcdc8d03ce1370ab -H "$H"
{"measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","source_host":"h1","target_host":"h2","metric":"latency","timestamp":"2026-01-01T12:00:00Z","object_path":"measurements/h1-h2/m-af1bc1c9ec934440bcdc8d03ce1370ab.json","status":"stored"}
$ curl -s http://127.0.0.1:8090/reports/r-af1bc1c9ec934440bcdc8d03ce1370ab -H "$H"
{"report_id":"r-af1bc1c9ec934440bcdc8d03ce1370ab","job_id":"job-dc8d15281bb546baa3f43eecfb663ffd","measurement_id":"m-af1bc1c9ec934440bcdc8d03ce1370ab","measurement_timestamp":"2026-01-01T12:00:00Z","generated_at":"2026-11-28T16:44:27.713236+00:00","result":{…}}
$ kubectl exec deploy/redis -- redis-cli HGETALL job:job-dc8d15281bb546baa3f43eecfb663ffd
measurement_id
m-af1bc1c9ec934440bcdc8d03ce1370ab
status
completed
report_id
r-af1bc1c9ec934440bcdc8d03ce1370ab
$ kubectl exec deploy/redis -- redis-cli HGETALL meas:m-af1bc1c9ec934440bcdc8d03ce1370ab
source_host
h1
…
status
stored
$ python - …
measurements/h1-h2/m-af1bc1c9ec934440bcdc8d03ce1370ab.json  ETag="0587be05be82b2fe3118063ad5dae9bc"  size=211  last_modified=2026-11-28T16:44:27Z
reports/r-af1bc1c9ec934440bcdc8d03ce1370ab.json  ETag="d04093baef3d2aa343f668b4018d43ad"  size=539  last_modified=2026-11-28T16:44:27Z
```

**Explanation:** every read gives the same answer as before the restart. The job is still
`completed` with its `report_id`; the measurement metadata is unchanged; the report still has
`generated_at` 16:44:27, so it was not written again. Both objects keep their ETag, size and
modification time, so Garage served the bytes it had stored before the restart. Redis reloaded its
append-only file from `redis-data`, and Garage its metadata and data from `garage-meta` and
`garage-data`.
