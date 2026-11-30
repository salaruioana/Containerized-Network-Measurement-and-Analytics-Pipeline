# Test Section: Eventing Trace

Collected on Nov 30, 2026 on a fresh Minikube cluster right after `make up`, with all services warm. I sent one Workflow B request and followed its `job_id` through the logs of the Measurement API and the storage, analytics and report functions.

## 1. One Workflow B Request

**Command (terminal 1, keep running):**

```bash
kubectl port-forward -n kourier-system svc/kourier 8090:80
```

**Command (terminal 2):**

```bash
curl -s http://127.0.0.1:8090/measurements/analyze \
  -H "Host: measurement-api.default.example.com" -H "Content-Type: application/json" \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,9,45,12],"unit":"ms","timestamp":"2026-01-01T12:00:00Z","analysis":"latency_summary","threshold_ms":30}'

curl -s http://127.0.0.1:8090/jobs/job-4697f9999b954e4a8b5c337ac7eb7fd9 \
  -H "Host: measurement-api.default.example.com"
```

**Output:**

```json
{"job_id":"job-4697f9999b954e4a8b5c337ac7eb7fd9","measurement_id":"m-81f0a86b1a244546bc6f73dee5c7844b","status":"queued"}
```

```json
{"job_id":"job-4697f9999b954e4a8b5c337ac7eb7fd9","measurement_id":"m-81f0a86b1a244546bc6f73dee5c7844b","status":"completed","report_id":"r-81f0a86b1a244546bc6f73dee5c7844b","result":{"measurement_id":"m-81f0a86b1a244546bc6f73dee5c7844b","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":17.4,"min_latency_ms":9,"max_latency_ms":45,"jitter_ms":18.0,"threshold_ms":30,"anomaly_detected":true,"quality":"critical"}}
```

**Explanation:** The API accepts the job as `queued`. Two seconds later the job is `completed` and carries the report ID and the result: average 17.4 ms, jitter 18.0 ms, and `critical` because the 45 ms sample is above the 30 ms threshold.

## 2. The Logs of Every Function, Filtered by `job_id`

**Command:**

```bash
for f in measurement-api storage-function analytics-function report-function error-logger-function; do
  echo "== $f"
  kubectl logs -l serving.knative.dev/service=$f -c user-container --tail=-1 | grep job-4697f9999b954e4a8b5c337ac7eb7fd9
done
```

**Output:**

```text
== measurement-api
2026-11-30 08:24:09,039 INFO aic-events: Emitted event id=c6524e61-1982-4b7e-afa8-18e3cb518eb4 type=measurement.created source=/measurement-api job_id=job-4697f9999b954e4a8b5c337ac7eb7fd9 incoming_id=None
2026-11-30 08:24:09,039 INFO measurement-api: Accepted job_id=job-4697f9999b954e4a8b5c337ac7eb7fd9 measurement_id=m-81f0a86b1a244546bc6f73dee5c7844b event_type=measurement.created event_id=c6524e61-1982-4b7e-afa8-18e3cb518eb4
INFO:     10.244.0.3:0 - "GET /jobs/job-4697f9999b954e4a8b5c337ac7eb7fd9 HTTP/1.1" 200 OK
== storage-function
2026-11-30 08:24:07,909 INFO aic-events: Received event id=c6524e61-1982-4b7e-afa8-18e3cb518eb4 type=measurement.created source=/measurement-api job_id=job-4697f9999b954e4a8b5c337ac7eb7fd9
2026-11-30 08:24:08,189 INFO storage-function: Stored raw measurement m-81f0a86b1a244546bc6f73dee5c7844b at measurements/h1-h2/m-81f0a86b1a244546bc6f73dee5c7844b.json for job_id=job-4697f9999b954e4a8b5c337ac7eb7fd9
2026-11-30 08:24:09,030 INFO aic-events: Emitted event id=a8f6b083-3c0b-4cc5-b9ac-2ee63a8dc9b3 type=measurement.analysis.requested source=/storage-function job_id=job-4697f9999b954e4a8b5c337ac7eb7fd9 incoming_id=c6524e61-1982-4b7e-afa8-18e3cb518eb4
2026-11-30 08:24:09,030 INFO storage-function: Job job-4697f9999b954e4a8b5c337ac7eb7fd9 stored and emitted measurement.analysis.requested (a8f6b083-3c0b-4cc5-b9ac-2ee63a8dc9b3) for measurement m-81f0a86b1a244546bc6f73dee5c7844b
== analytics-function
2026-11-30 08:24:08,260 INFO aic-events: Received event id=a8f6b083-3c0b-4cc5-b9ac-2ee63a8dc9b3 type=measurement.analysis.requested source=/storage-function job_id=job-4697f9999b954e4a8b5c337ac7eb7fd9
2026-11-30 08:24:09,024 INFO aic-events: Emitted event id=19aef6af-5a32-4024-a603-28b4f05884bb type=analysis.completed source=/analytics-function job_id=job-4697f9999b954e4a8b5c337ac7eb7fd9 incoming_id=a8f6b083-3c0b-4cc5-b9ac-2ee63a8dc9b3
2026-11-30 08:24:09,024 INFO analytics-function: Job job-4697f9999b954e4a8b5c337ac7eb7fd9 analyzed (latency, critical)
== report-function
2026-11-30 08:24:08,772 INFO aic-events: Received event id=19aef6af-5a32-4024-a603-28b4f05884bb type=analysis.completed source=/analytics-function job_id=job-4697f9999b954e4a8b5c337ac7eb7fd9
2026-11-30 08:24:09,007 INFO report-function: Stored report r-81f0a86b1a244546bc6f73dee5c7844b for job job-4697f9999b954e4a8b5c337ac7eb7fd9
2026-11-30 08:24:09,011 INFO report-function: Job job-4697f9999b954e4a8b5c337ac7eb7fd9 completed with report r-81f0a86b1a244546bc6f73dee5c7844b (event id=19aef6af-5a32-4024-a603-28b4f05884bb)
== error-logger-function
```

**Explanation:** Every function logs one `Received event` line with the CloudEvent `id`, `type`, `source` and `job_id`. The line comes from `events.parse()`, so the format is the same everywhere. When a function emits, it logs the new event ID next to the `incoming_id` of the event it was answering, and the IDs alone are enough to rebuild the chain:

| Event ID | Type | Emitted by | Received by |
|---|---|---|---|
| `c6524e61…` | `measurement.created` | `/measurement-api` | storage-function |
| `a8f6b083…` | `measurement.analysis.requested` | `/storage-function` (`incoming_id=c6524e61…`) | analytics-function |
| `19aef6af…` | `analysis.completed` | `/analytics-function` (`incoming_id=a8f6b083…`) | report-function |

The error logger has no line for this job, because nothing failed and no `measurement.failed` was emitted.

The timestamps look backwards at first: each `Emitted` line is later than the `Received` line of the next function. `emit()` logs only once the Broker has accepted the event, and with the InMemoryChannel the Broker answers only after the subscriber has answered (see the Deployment section). The report function finishes at 08:24:09.011, and then the emits return up the chain: analytics at .024, storage at .030 and the API at .039.
