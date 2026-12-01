# Test Section: Workflows A–C and Bruno

Evidence for the "Workflow tests" of the assignment, in the team format: **command**, **output**, **short explanation**. Every request goes through Kourier with the `Host` header. Only real outputs are included; long ids are shortened with `…` where noted.

| Assignment requirement | Workflow | Status |
|---|---|---|
| initial `202` response | A | captured (§1, from `raw-object-evidence.md`) |
| | B | captured (§2, from `eventing-trace.md`) |
| | C | captured (§3.2) |
| job transitions `queued` → terminal status | A | captured (§1, from `raw-object-evidence.md`) |
| | B | captured (§2): final job and the status change of each function in its log |
| | C | captured (§3.2): final job and the status change of each function in its log |
| raw measurement object | A | captured (§1, from `raw-object-evidence.md`) |
| final report | B | captured (§2.1) |
| | C | captured (§3.2, §4) |
| JSON and CSV of the same report | B | captured (§2.1) |
| | C | captured (§4) |
| `404` for an unknown measurement in Workflow C | C | captured on the full cluster (§3.3) and without the pipeline (§5.2) |
| Bruno collection | all | full cluster: 11 of 11 (report §4.1, 1 Dec); API alone: 8 of 11 (§5.2) |
| black-box API suite | all | full cluster: 31 of 31 (report §4.1, 1 Dec); API alone: 19 of the then 30 (§5.3) |

> §3 and §4 come from one shell session on the full cluster (`make up`, 30 Nov 2026); nothing in them is reconstructed or estimated.

---

## 0. Setup

**Command:**

```bash
cd Assignment2
make up
kubectl get ksvc,broker,trigger
kubectl port-forward -n kourier-system svc/kourier 8090:80 &
PF=$!
API=http://127.0.0.1:8090
H='Host: measurement-api.default.example.com'

poll() {
  last=""
  for _ in $(seq 1 240); do
    s=$(curl -s -H "$H" "$API/jobs/$1" | python3 -c 'import sys, json; print(json.load(sys.stdin)["status"])')
    [ "$s" != "$last" ] && echo "$(date -u +%H:%M:%S.%3N) $s" && last=$s
    case $s in completed|failed_*) break ;; esac
    sleep 0.1
  done
  curl -s -H "$H" "$API/jobs/$1"; echo
}
```

**Explanation:** Kourier routes by hostname, so every request carries `Host: measurement-api.default.example.com`. `poll` samples the job every 100 ms and prints only changes, which makes short-lived states such as `stored` and `analyzed` visible.

---

## 1. Workflow A: store only

**Source:** `evidence/raw-object-evidence.md`, first part (Sebastian), run on 26 Nov 2026 against the full cluster. Reproduced here in short; the full commands, the Garage download and the object ETag are in that file.

**Command:**

```bash
curl -s -X POST $API/measurements -H "$H" -H "Content-Type: application/json" \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,13,12,15],"timestamp":"2026-06-22T10:00:00Z"}'
curl -s $API/jobs/job-61fd278aaf9d4863b4047da5cb17469f -H "$H"
curl -s $API/measurements/m-51b9ab431169455e8a466d9db3e81b55 -H "$H"
```

**Output:**

```json
{"job_id":"job-61fd278aaf9d4863b4047da5cb17469f","measurement_id":"m-51b9ab431169455e8a466d9db3e81b55","status":"queued"}
{"job_id":"job-61fd278aaf9d4863b4047da5cb17469f","measurement_id":"m-51b9ab431169455e8a466d9db3e81b55","status":"completed"}
{"measurement_id":"m-51b9ab431169455e8a466d9db3e81b55","source_host":"h1","target_host":"h2","metric":"latency","timestamp":"2026-06-22T10:00:00Z","object_path":"measurements/h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json","status":"stored"}
```

Raw object downloaded from Garage at `measurements/h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json`:

```json
{"measurement_id":"m-51b9ab431169455e8a466d9db3e81b55","source_host":"h1","target_host":"h2","metric":"latency","values":[10.0,11.0,13.0,12.0,15.0],"timestamp":"2026-06-22T10:00:00Z"}
```

**Explanation:** The API answers `202` with `status: queued` before any work is done. The storage function stores the raw object, writes `meas:<id>` and marks the job `completed` (`queued → completed`). The completed job has no `report_id` and no `result`, because Workflow A never requests an analysis. `GET /measurements` returns the metadata with `object_path`, not the samples.

---

## 2. Workflow B: store and analyse

**Source:** `evidence/eventing-trace.md` §1–2 (Attila), run on 30 Nov 2026 against the full cluster. The full log output and the event-ID chain are in that file.

**Command:**

```bash
curl -s $API/measurements/analyze -H "$H" -H "Content-Type: application/json" \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,9,45,12],"unit":"ms","timestamp":"2026-01-01T12:00:00Z","analysis":"latency_summary","threshold_ms":30}'
curl -s $API/jobs/job-4697f9999b954e4a8b5c337ac7eb7fd9 -H "$H"
for f in storage-function analytics-function report-function; do
  kubectl logs -l serving.knative.dev/service=$f -c user-container --tail=-1 | grep job-4697f9999b954e4a8b5c337ac7eb7fd9
done
```

**Output:**

```json
{"job_id":"job-4697f9999b954e4a8b5c337ac7eb7fd9","measurement_id":"m-81f0a86b1a244546bc6f73dee5c7844b","status":"queued"}
```

```json
{"job_id":"job-4697f9999b954e4a8b5c337ac7eb7fd9","measurement_id":"m-81f0a86b1a244546bc6f73dee5c7844b","status":"completed","report_id":"r-81f0a86b1a244546bc6f73dee5c7844b","result":{"measurement_id":"m-81f0a86b1a244546bc6f73dee5c7844b","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":17.4,"min_latency_ms":9,"max_latency_ms":45,"jitter_ms":18.0,"threshold_ms":30,"anomaly_detected":true,"quality":"critical"}}
```

The status change written by each function, from its log (excerpt):

```text
storage-function:   08:24:08,189 Stored raw measurement m-81f0a86b… at measurements/h1-h2/m-81f0a86b….json
storage-function:   08:24:09,030 Job job-4697f999… stored and emitted measurement.analysis.requested
analytics-function: 08:24:09,024 Job job-4697f999… analyzed (latency, critical)
report-function:    08:24:09,007 Stored report r-81f0a86b… for job job-4697f999…
report-function:    08:24:09,011 Job job-4697f999… completed with report r-81f0a86b…
```

**Explanation:** The API answers `202` with `status: queued`. The job then passes through `stored` (storage function), `analyzed` (analytics function) and `completed` (report function); each function logs its transition. The final job carries `report_id` = `r-` + the measurement suffix and the result the API joined in from the report: average 17.4 ms, min 9, max 45, jitter 18.0 and `critical`, because the 45 ms sample is above the 30 ms threshold. These are the numbers the assignment expects. The run took about two seconds, too short to see `stored` and `analyzed` by polling the API, so the transitions are shown by the function logs; the `poll` helper in §0 can show them through the API on a slower (cold) run.

### 2.1 The final report of a Workflow B job, as JSON and as CSV

**Source:** a second Workflow B run with the same body, on 1 Dec 2026 on the full cluster, with the setup of §0.

**Command:**

```bash
ACK=$(curl -s -w '\nHTTP %{http_code}' -X POST $API/measurements/analyze -H "$H" -H "Content-Type: application/json" \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,9,45,12],"unit":"ms","timestamp":"2026-01-01T12:00:00Z","analysis":"latency_summary","threshold_ms":30}')
echo "$ACK"
JOB=$(echo "$ACK" | head -1 | python3 -c 'import sys, json; print(json.load(sys.stdin)["job_id"])')
M=$(echo "$ACK" | head -1 | python3 -c 'import sys, json; print(json.load(sys.stdin)["measurement_id"])')
poll "$JOB"
curl -s -i $API/reports/r-${M#m-} -H "$H"
curl -s -i "$API/reports/r-${M#m-}?format=csv" -H "$H"
```

**Output:**

```text
{"job_id":"job-b711bda7d4b24c70ac5472f52a161533","measurement_id":"m-1f6f8063e27540418560cd1d2235e9f3","status":"queued"}
HTTP 202
21:13:17.954 completed
{"job_id":"job-b711bda7d4b24c70ac5472f52a161533","measurement_id":"m-1f6f8063e27540418560cd1d2235e9f3","status":"completed","report_id":"r-1f6f8063e27540418560cd1d2235e9f3","result":{"measurement_id":"m-1f6f8063e27540418560cd1d2235e9f3","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":17.4,"min_latency_ms":9,"max_latency_ms":45,"jitter_ms":18.0,"threshold_ms":30,"anomaly_detected":true,"quality":"critical"}}
```

```text
HTTP/1.1 200 OK
content-length: 507
content-type: application/json
date: Tue, 01 Dec 2026 21:13:17 GMT
server: envoy
x-envoy-upstream-service-time: 6

{"report_id":"r-1f6f8063e27540418560cd1d2235e9f3","job_id":"job-b711bda7d4b24c70ac5472f52a161533","measurement_id":"m-1f6f8063e27540418560cd1d2235e9f3","measurement_timestamp":"2026-01-01T12:00:00Z","generated_at":"2026-12-01T21:13:17.295889+00:00","result":{"measurement_id":"m-1f6f8063e27540418560cd1d2235e9f3","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":17.4,"min_latency_ms":9,"max_latency_ms":45,"jitter_ms":18.0,"threshold_ms":30,"anomaly_detected":true,"quality":"critical"}}
```

```text
HTTP/1.1 200 OK
content-length: 217
content-type: text/csv; charset=utf-8
date: Tue, 01 Dec 2026 21:13:17 GMT
server: envoy
x-envoy-upstream-service-time: 5

measurement_id,metric,unit,sample_count,average_latency_ms,min_latency_ms,max_latency_ms,jitter_ms,threshold_ms,anomaly_detected,quality
m-1f6f8063e27540418560cd1d2235e9f3,latency,ms,5,17.4,9,45,18.0,30,true,critical
```

**Explanation:** The stored report of the Workflow B job: `report_id` is `r-` + the measurement suffix, it records the producing `job_id`, the measurement's own timestamp and `generated_at`, and embeds the result the job showed (17.4 ms average, `critical`). The CSV is the same `result` as one header row and one data row. This job is also the one replayed in the idempotency test (`evidence/idempotency.md` §2).

---

## 3. Workflow C: analyse a stored measurement

**Source:** run on 30 Nov 2026 against the full cluster, directly after `make up`.

### 3.1 Store a measurement first (Workflow A)

**Command:**

```bash
ACK=$(curl -s -X POST $API/measurements -H "$H" -H "Content-Type: application/json" \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,13,12,15],"timestamp":"2026-06-22T10:00:00Z"}')
echo "$ACK"
JOB_A=$(echo "$ACK" | python3 -c 'import sys, json; print(json.load(sys.stdin)["job_id"])')
M_A=$(echo "$ACK" | python3 -c 'import sys, json; print(json.load(sys.stdin)["measurement_id"])')
poll "$JOB_A"
```

**Output:**

```text
{"job_id":"job-4e1e869d50c64b80b5bdff3851d99649","measurement_id":"m-1b8d4cdc6a6f416b9d237348633a2cc5","status":"queued"}
19:16:04.560 completed
{"job_id":"job-4e1e869d50c64b80b5bdff3851d99649","measurement_id":"m-1b8d4cdc6a6f416b9d237348633a2cc5","status":"completed"}
```

**Explanation:** Workflow A stores `m-1b8d4cdc…` and completes without a report, as in §1. This is the measurement Workflow C analyses.

### 3.2 Analyse it with its own threshold

**Command:**

```bash
ACK=$(curl -s -w '\nHTTP %{http_code}' -X POST $API/measurements/$M_A/analyze -H "$H" \
  -H "Content-Type: application/json" -d '{"analysis":"latency_summary","threshold_ms":25}')
echo "$ACK"
JOB_C=$(echo "$ACK" | head -1 | python3 -c 'import sys, json; print(json.load(sys.stdin)["job_id"])')
poll "$JOB_C"
curl -s $API/reports/r-${M_A#m-} -H "$H" | python3 -m json.tool
for f in analytics-function report-function storage-function; do
  kubectl logs -l serving.knative.dev/service=$f -c user-container --tail=-1 | grep "$JOB_C"
done
```

**Output:**

```text
{"job_id":"job-6b9962086e9147538727738331c0493e","measurement_id":"m-1b8d4cdc6a6f416b9d237348633a2cc5","status":"queued"}
HTTP 202
19:16:04.932 completed
{"job_id":"job-6b9962086e9147538727738331c0493e","measurement_id":"m-1b8d4cdc6a6f416b9d237348633a2cc5","status":"completed","report_id":"r-1b8d4cdc6a6f416b9d237348633a2cc5","result":{"measurement_id":"m-1b8d4cdc6a6f416b9d237348633a2cc5","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":12.2,"min_latency_ms":10,"max_latency_ms":15,"jitter_ms":1.8,"threshold_ms":25,"anomaly_detected":false,"quality":"nominal"}}
```

```json
{
    "report_id": "r-1b8d4cdc6a6f416b9d237348633a2cc5",
    "job_id": "job-6b9962086e9147538727738331c0493e",
    "measurement_id": "m-1b8d4cdc6a6f416b9d237348633a2cc5",
    "measurement_timestamp": "2026-06-22T10:00:00Z",
    "generated_at": "2026-11-30T19:16:04.880451+00:00",
    "result": {
        "measurement_id": "m-1b8d4cdc6a6f416b9d237348633a2cc5",
        "metric": "latency",
        "unit": "ms",
        "sample_count": 5,
        "average_latency_ms": 12.2,
        "min_latency_ms": 10,
        "max_latency_ms": 15,
        "jitter_ms": 1.8,
        "threshold_ms": 25,
        "anomaly_detected": false,
        "quality": "nominal"
    }
}
```

The status change written by each function, from its log (excerpt; the storage function has no line for this job):

```text
analytics-function: 19:16:04,651 Received event id=7bd434fe… type=measurement.analysis.requested source=/measurement-api job_id=job-6b996208…
analytics-function: 19:16:04,889 Emitted event id=663b084b… type=analysis.completed source=/analytics-function job_id=job-6b996208… incoming_id=7bd434fe…
analytics-function: 19:16:04,889 Job job-6b996208… analyzed (latency, nominal)
report-function:    19:16:04,809 Received event id=663b084b… type=analysis.completed source=/analytics-function job_id=job-6b996208…
report-function:    19:16:04,886 Stored report r-1b8d4cdc… for job job-6b996208…
report-function:    19:16:04,887 Job job-6b996208… completed with report r-1b8d4cdc… (event id=663b084b…)
```

**Explanation:** The API answers `202` with a new `job_id` and the same `measurement_id`; the measurement is not stored again. The API emits `measurement.analysis.requested` itself (`source=/measurement-api`), so the job goes `queued → analyzed → completed` and the storage function never sees it, which is why it has no log line for this job. The analytics function reads the stored samples and applies the threshold from the request (25 ms): average 12.2 ms, min 10, max 15, jitter 1.8, no anomaly, `nominal`, the numbers the assignment expects. The report gets `r-` + the measurement suffix. As in §2 the run took well under a second, so `poll` saw only `completed`; the function logs show the transitions. The analytics function writes its `analyzed` line after the Broker accepted `analysis.completed` (it sets the status first, see `docs/analytics-function-section.md`), so that line is timestamped after the report function already received the event.

### 3.3 Unknown measurement: `404` and no job

**Command:**

```bash
kubectl exec deploy/redis -- redis-cli --scan --pattern 'job:*' | wc -l
curl -s -w '\nHTTP %{http_code}\n' -X POST $API/measurements/m-does-not-exist/analyze -H "$H" \
  -H "Content-Type: application/json" -d '{"analysis":"latency_summary"}'
kubectl exec deploy/redis -- redis-cli --scan --pattern 'job:*' | wc -l
```

**Output:**

```text
2
{"error":"measurement not found"}
HTTP 404
2
```

**Explanation:** Before the request Redis holds two jobs, those of §3.1 and §3.2. The API looks up `meas:m-does-not-exist`, finds nothing and answers `404` with the error format before it creates a job or emits an event, so the job count is still 2 afterwards.

---

## 4. The same report as JSON and as CSV

**Source:** the Workflow C report from §3.2, same session.

**Command:**

```bash
R=r-${M_A#m-}
curl -s -i $API/reports/$R -H "$H"
curl -s -i "$API/reports/$R?format=csv" -H "$H"
kubectl exec deploy/garage -- /garage bucket info reports
```

**Output:**

```text
HTTP/1.1 200 OK
content-length: 507
content-type: application/json
date: Mon, 30 Nov 2026 19:16:04 GMT
server: envoy
x-envoy-upstream-service-time: 3

{"report_id":"r-1b8d4cdc6a6f416b9d237348633a2cc5","job_id":"job-6b9962086e9147538727738331c0493e","measurement_id":"m-1b8d4cdc6a6f416b9d237348633a2cc5","measurement_timestamp":"2026-06-22T10:00:00Z","generated_at":"2026-11-30T19:16:04.880451+00:00","result":{"measurement_id":"m-1b8d4cdc6a6f416b9d237348633a2cc5","metric":"latency","unit":"ms","sample_count":5,"average_latency_ms":12.2,"min_latency_ms":10,"max_latency_ms":15,"jitter_ms":1.8,"threshold_ms":25,"anomaly_detected":false,"quality":"nominal"}}
```

```text
HTTP/1.1 200 OK
content-length: 217
content-type: text/csv; charset=utf-8
date: Mon, 30 Nov 2026 19:16:04 GMT
server: envoy
x-envoy-upstream-service-time: 2

measurement_id,metric,unit,sample_count,average_latency_ms,min_latency_ms,max_latency_ms,jitter_ms,threshold_ms,anomaly_detected,quality
m-1b8d4cdc6a6f416b9d237348633a2cc5,latency,ms,5,12.2,10,15,1.8,25,false,nominal
```

`garage bucket info reports` (excerpt):

```text
Size:            539 B (539 B)
Objects:         1
Global alias:    reports
```

**Explanation:** Both answers are the same stored report. The JSON is the report document; the CSV has one header row and one data row whose columns are exactly the fields of `result`, in the same order. After both reads the `reports` bucket of the fresh cluster holds one object, the JSON report of §3.2: the API renders CSV on every read and never stores it (see `evidence/garage-and-redis.md` §3 for a listing after 30 reports).

---

## 5. Evidence captured before the functions were deployed (19 Nov 2026)

The cluster then ran Knative, Redis, Garage, the broker and `measurement-api`, but no function and no Trigger. These runs show the API side on its own; they are not a substitute for §2–§4.

### 5.1 API through Kourier

**Command:**

```bash
kubectl get ksvc measurement-api
curl -s -w '\nHTTP %{http_code}\n' -H "$H" $API/health
curl -s -w '\nHTTP %{http_code}\n' -H "$H" -H "Content-Type: application/json" -d '{}' $API/measurements
curl -s -w '\nHTTP %{http_code}\n' -H "$H" -H "Content-Type: application/json" \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,12,13,15],"unit":"ms","timestamp":"2026-01-01T12:00:00Z"}' $API/measurements
curl -s -o /dev/null -w 'HTTP %{http_code}\n' $API/health 
```

**Output:**

```text
NAME              URL                                          LATESTCREATED           LATESTREADY             READY   REASON
measurement-api   http://measurement-api.default.example.com   measurement-api-00001   measurement-api-00001   True

{"status":"UP","service":"measurement-api"}
HTTP 200
{"error":"source_host: Field required"}
HTTP 400
{"job_id":"job-9cb67f93712c4bb8a16e17d012a8dab8","measurement_id":"m-d550539fece942bf99584c41cd76fbe4","status":"queued"}
HTTP 202
HTTP 404
```

API log of the `202` request (`kubectl logs -l serving.knative.dev/service=measurement-api -c user-container`):

```text
INFO httpx: HTTP Request: POST http://broker-ingress.knative-eventing.svc.cluster.local/default/default "HTTP/1.1 202 Accepted"
INFO aic-events: Emitted event id=d6e40794-a7b0-4260-9bd4-bb26fd4154af type=measurement.created source=/measurement-api job_id=job-9cb67f93712c4bb8a16e17d012a8dab8 incoming_id=None
INFO measurement-api: Accepted job_id=job-9cb67f93712c4bb8a16e17d012a8dab8 measurement_id=m-d550539fece942bf99584c41cd76fbe4 event_type=measurement.created event_id=d6e40794-a7b0-4260-9bd4-bb26fd4154af
```

`kubectl exec deploy/redis -- redis-cli HGETALL job:job-9cb67f93712c4bb8a16e17d012a8dab8`:

```text
measurement_id
m-d550539fece942bf99584c41cd76fbe4
status
queued
```

**Explanation:** The service is Ready and public through Kourier; without the `Host` header Kourier answers `404`. An invalid body is `400` with the error format and creates no job. A valid body is written to Redis as `queued` and only then emitted; the broker answered `202 Accepted`, after which the API answered `202`. The job stays `queued` here because no Trigger and no storage function existed yet.

### 5.2 Bruno

**Command:** `cd bruno && npx @usebruno/cli run --env "Port-forward"`

**Output (summary of the run):**

| Request | Status | Assertion |
|---|---|---|
| Health | 200 | pass |
| Submit Measurement (Workflow A) | 202 | pass |
| Submit and Analyze (Workflow B) | 202 | pass |
| Analyze Stored Measurement (Workflow C) | 404 `measurement not found` | fail: expects 202 |
| Get Job | 200 | pass |
| Get Measurement | 404 `measurement not found` | fail: expects 200 |
| Get Report | 404 `report not found` | fail: expects 200 |
| Errors / Missing Field (400) | 400 `target_host: Field required` | pass |
| Errors / No Samples (400) | 400 `values_ms: invalid value` | pass |
| Errors / Unknown Job (404) | 404 `job not found` | pass |
| Errors / Analyze Unknown Measurement (404) | 404 `measurement not found` | pass |

```text
Requests: 11 (8 Passed, 3 Failed) · Assertions: 9/12
```

**Explanation:** The three failures are correct answers of the API for data that did not exist yet: `meas:<id>` is written by the storage function and the report by the report function, neither of which was deployed. On the complete cluster all 11 requests pass (report §4.1, run on 28 Nov 2026).

### 5.3 Public API suite

**Command:**

```bash
cd tests && API_BASE_URL=http://127.0.0.1:8090 API_HOST_HEADER=measurement-api.default.example.com \
  pytest -k "TestHealth or test_a_submitted_measurement_is_accepted_immediately or test_an_invalid_body_is_rejected_without_creating_a_job or test_an_unknown_job_is_a_404 or TestErrors"
```

**Output:** 19 passed (health, the Workflow A `202`, every `400` and `404` case). The other 11 of the 30 tests wait for a job to reach `completed` and need the full pipeline; on the complete cluster all 30 pass with `make test-api` (report §4.1, run on 28 Nov 2026).
