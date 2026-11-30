# Test Section: Workflows A–C and Bruno

Evidence for the "Workflow tests" of the assignment, in the team format: **command**, **output**, **short explanation**. Every request goes through Kourier with the `Host` header. Only real outputs are included; long ids are shortened with `…` where noted.

| Assignment requirement | Workflow | Status |
|---|---|---|
| initial `202` response | A | captured (§1, from `raw-object-evidence.md`) |
| | B | captured (§2, from `eventing-trace.md`) |
| | C | **pending** (§3) |
| job transitions `queued` → terminal status | A | captured (§1, from `raw-object-evidence.md`) |
| | B | captured (§2): final job and the status change of each function in its log |
| | C | **pending** (§3) |
| raw measurement object | A | captured (§1, from `raw-object-evidence.md`) |
| final report | B | result captured (§2); report document **pending** (§4) |
| | C | **pending** (§3) |
| JSON and CSV of the same report | B | **pending** (§4) |
| `404` for an unknown measurement in Workflow C | C | captured without the full pipeline (§5.2); full run **pending** (§3.3) |
| Bruno collection | all | full cluster: 11 of 11 (report §4.1, 28 Nov); API alone: 8 of 11 (§5.2) |
| black-box API suite | all | full cluster: 30 of 30 (report §4.1, 28 Nov); API alone: 19 of 30 (§5.3) |

> **Pending** sections list the exact commands. Their output blocks are filled in from a run on the full cluster (`make up`); nothing in them is reconstructed or estimated.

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

**Source:** `evidence/raw-object-evidence.md` §1 (Sebastian), run on 26 Nov 2026 against the full cluster. Reproduced here in short; the full commands, the Garage download and the object ETag are in that file.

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

---

## 3. Workflow C: analyse a stored measurement

**Status: pending.**

### 3.1 Store a measurement first (Workflow A)

```bash
ACK=$(curl -s -X POST $API/measurements -H "$H" -H "Content-Type: application/json" \
  -d '{"source_host":"h1","target_host":"h2","metric":"latency","values_ms":[10,11,13,12,15],"timestamp":"2026-06-22T10:00:00Z"}')
JOB_A=$(echo "$ACK" | python3 -c 'import sys, json; print(json.load(sys.stdin)["job_id"])')
M_A=$(echo "$ACK" | python3 -c 'import sys, json; print(json.load(sys.stdin)["measurement_id"])')
poll "$JOB_A"
```

### 3.2 Analyse it with its own threshold

**Command:**

```bash
ACK=$(curl -s -X POST $API/measurements/$M_A/analyze -H "$H" -H "Content-Type: application/json" \
  -d '{"analysis":"latency_summary","threshold_ms":25}')
echo "$ACK"
JOB_C=$(echo "$ACK" | python3 -c 'import sys, json; print(json.load(sys.stdin)["job_id"])')
poll "$JOB_C"
curl -s $API/reports/r-${M_A#m-} -H "$H" | python3 -m json.tool
```

**Output:**

```text
[PENDING: 202 with a new job_id and the same measurement_id]
[PENDING: status changes queued → analyzed → completed]
[PENDING: report JSON]
```

**Expected:** average 12.2, min 10, max 15, `threshold_ms` 25, `anomaly_detected` false, `quality` nominal; no `stored` state, because the measurement was already stored.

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
[PENDING: job count before, the 404 answer, job count after (unchanged)]
```

**Explanation:** [PENDING.]

---

## 4. The same report as JSON and as CSV

**Status: pending.**

**Command:**

```bash
curl -s -i $API/reports/r-81f0a86b1a244546bc6f73dee5c7844b -H "$H"
curl -s -i "$API/reports/r-81f0a86b1a244546bc6f73dee5c7844b?format=csv" -H "$H"
kubectl exec deploy/garage -- /garage bucket info reports
```

**Output:**

```text
[PENDING: JSON response with headers]
[PENDING: CSV response with Content-Type: text/csv, 1 header row and 1 data row]
```

**Explanation:** [PENDING. Point to check: the CSV columns are exactly the fields of `result` and the `reports` bucket holds only `.json` objects (see `evidence/garage-and-redis.md` for the bucket listing), because the API renders CSV on every read and never stores it.]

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
