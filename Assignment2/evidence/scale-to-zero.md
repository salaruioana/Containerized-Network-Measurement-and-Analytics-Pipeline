# Test Section: Scale-to-Zero and Cold Start

Collected on Nov 30, 2026 on the same cluster as the eventing trace, right after it. Every Knative Service uses `autoscaling.knative.dev/min-scale: "0"`. The Kourier port-forward from the eventing trace stays open: `kubectl port-forward -n kourier-system svc/kourier 8090:80`.

## 1. The Functions Scale to Zero

**Command:**

```bash
kubectl get pods -w -l serving.knative.dev/service    # timestamps added with: | while read -r l; do echo "$(date -u +%T) $l"; done
kubectl get pods
```

**Output** (last request at 08:24:09; repeated watch lines removed):

```text
08:24:23 NAME                                                      READY   STATUS    RESTARTS   AGE
08:24:23 analytics-function-00001-deployment-8fff756b4-dfkf6       2/2     Running   0          40s
08:24:23 error-logger-function-00001-deployment-5bc6dcd989-lmgnq   2/2     Running   0          40s
08:24:23 measurement-api-00001-deployment-66c9987949-bjk7h         2/2     Running   0          41s
08:24:23 report-function-00001-deployment-56f85f8bbf-cpfqd         2/2     Running   0          40s
08:24:23 storage-function-00001-deployment-6fd64558d9-v8ghm        2/2     Running   0          41s
08:24:49 error-logger-function-00001-deployment-5bc6dcd989-lmgnq   2/2     Terminating   0          66s
08:25:09 storage-function-00001-deployment-6fd64558d9-v8ghm        2/2     Terminating   0          87s
08:25:09 analytics-function-00001-deployment-8fff756b4-dfkf6       2/2     Terminating   0          86s
08:25:10 report-function-00001-deployment-56f85f8bbf-cpfqd         2/2     Terminating   0          87s
08:25:11 measurement-api-00001-deployment-66c9987949-bjk7h         2/2     Terminating   0          89s
08:25:19 error-logger-function-00001-deployment-5bc6dcd989-lmgnq   0/2     Completed     0          96s
08:25:41 storage-function-00001-deployment-6fd64558d9-v8ghm        0/2     Completed     0          119s
08:25:41 analytics-function-00001-deployment-8fff756b4-dfkf6       0/2     Completed     0          118s
08:25:41 report-function-00001-deployment-56f85f8bbf-cpfqd         0/2     Completed     0          118s
08:25:42 measurement-api-00001-deployment-66c9987949-bjk7h         0/2     Completed     0          2m
```

```text
NAME                      READY   STATUS      RESTARTS   AGE
garage-5d89699b6b-hnjhz   1/1     Running     0          3m50s
garage-init-6cktk         0/1     Completed   0          3m50s
redis-7696688b9b-6vs4n    1/1     Running     0          3m50s
```

**Explanation:** Knative starts terminating the pods of the API and the three functions about 60 s after the last request (08:24:09). By 08:25:42, 93 s after the request, none is left. The error logger went first, at 08:24:49: it never received an event, so its 60 s idle time started when it became Ready. Redis and Garage keep running because they are plain Deployments. They hold all the state, so stopping the functions loses nothing.

## 2. Cold and Warm `/health`

**Command:**

```bash
kubectl get pods -l serving.knative.dev/service=measurement-api
for i in 1 2 3 4; do
  curl -s -w '  HTTP %{http_code} time_total=%{time_total}s\n' http://127.0.0.1:8090/health \
    -H "Host: measurement-api.default.example.com"
done
```

**Output:**

```text
No resources found in default namespace.
{"status":"UP","service":"measurement-api"}  HTTP 200 time_total=2.040484s
{"status":"UP","service":"measurement-api"}  HTTP 200 time_total=0.014137s
{"status":"UP","service":"measurement-api"}  HTTP 200 time_total=0.035773s
{"status":"UP","service":"measurement-api"}  HTTP 200 time_total=0.006255s
```

**Explanation:** No API pod is running, so the first request is cold and takes 2.04 s: the Knative activator holds it until a new pod has started and passed its readiness check. The next three requests go straight to that pod and take 6 to 36 ms. One cold service therefore costs about 2 s.

## 3. Workflow B from Zero

**Command (terminal 2, after all function pods were gone again):**

```bash
kubectl get pods -w -l serving.knative.dev/service

curl -s -w '\n  HTTP %{http_code} time_total=%{time_total}s\n' http://127.0.0.1:8090/measurements/analyze \
  -H "Host: measurement-api.default.example.com" -H "Content-Type: application/json" \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,9,45,12],"unit":"ms","timestamp":"2026-01-01T12:00:00Z","analysis":"latency_summary","threshold_ms":30}'

curl -s http://127.0.0.1:8090/jobs/job-c54e508fd2744df3b9e21f933e2c9b32 \
  -H "Host: measurement-api.default.example.com"
```

**Output** (`POST` sent at 08:27:30):

```text
{"job_id":"job-c54e508fd2744df3b9e21f933e2c9b32","measurement_id":"m-b6b6f5e43cd941f589121955af24c5c0","status":"queued"}
  HTTP 202 time_total=7.026573s
08:27:37 status=completed
```

```text
08:27:30 measurement-api-00001-deployment-66c9987949-jw9m2    0/2     Pending             0          0s
08:27:30 measurement-api-00001-deployment-66c9987949-jw9m2    0/2     ContainerCreating   0          0s
08:27:31 measurement-api-00001-deployment-66c9987949-jw9m2    2/2     Running             0          1s
08:27:31 storage-function-00001-deployment-6fd64558d9-44rvq   0/2     Pending             0          0s
08:27:32 storage-function-00001-deployment-6fd64558d9-44rvq   0/2     ContainerCreating   0          1s
08:27:32 storage-function-00001-deployment-6fd64558d9-44rvq   1/2     Running             0          1s
08:27:33 analytics-function-00001-deployment-8fff756b4-fcpc4  0/2     Pending             0          0s
08:27:34 analytics-function-00001-deployment-8fff756b4-fcpc4  0/2     ContainerCreating   0          1s
08:27:35 analytics-function-00001-deployment-8fff756b4-fcpc4  2/2     Running             0          2s
08:27:35 report-function-00001-deployment-56f85f8bbf-zzd89    0/2     Pending             0          0s
08:27:36 report-function-00001-deployment-56f85f8bbf-zzd89    0/2     ContainerCreating   0          1s
08:27:37 report-function-00001-deployment-56f85f8bbf-zzd89    2/2     Running             0          2s
```

For comparison, the same request right afterwards with every pod warm:

```text
{"job_id":"job-4655302b4a0c4cd8b784a9bef750dfa7","measurement_id":"m-910215584f3446dd8742598e8ab26998","status":"queued"}
  HTTP 202 time_total=0.120350s
```

**Explanation:** The pods start one after another in the order of the event chain: the API at 08:27:30, storage at :31, analytics at :33 and report at :35. A function starts only when its Trigger delivers the event the previous function emitted. The first poll, at 08:27:37, already shows `completed`.

The `POST` took 7.0 s cold and 0.12 s warm. With the InMemoryChannel the API's emit returns only after the whole chain behind it has answered (see the Deployment section), so the cold starts of the four services add up one after the other. That is also why the emit timeout in `aic_common/events.py` went from 5 s to 30 s: with 5 s, the first Workflow B after scale-to-zero failed with `503`. The Deployment section measured about 9 s for the same case. Starting the whole pipeline from zero on Minikube takes 7 to 9 s.
