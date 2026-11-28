# Raw-Object Evidence for Workflows A–C and Idempotency (`#181`)

Evidence collected against the live Minikube + Knative cluster in **command**, **output**, and **short explanation** format for Yaron's Workflows A–C section (`#178`) and Ioana's Idempotency section (`#186`).

---

## 1. Raw Measurement Download for the Workflows A–C Section (`#178`)

**Command:**

```bash
# Submit canonical Workflow A measurement through Kourier
curl -s -X POST http://127.0.0.1:8090/measurements \
  -H "Host: measurement-api.default.example.com" \
  -H "Content-Type: application/json" \
  -d '{
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values_ms": [10, 11, 13, 12, 15],
    "timestamp": "2026-06-22T10:00:00Z"
  }'

# Poll job and inspect measurement metadata
curl -s http://127.0.0.1:8090/jobs/job-61fd278aaf9d4863b4047da5cb17469f \
  -H "Host: measurement-api.default.example.com"
curl -s http://127.0.0.1:8090/measurements/m-51b9ab431169455e8a466d9db3e81b55 \
  -H "Host: measurement-api.default.example.com"

# Download the stored raw object directly from Garage (measurements bucket)
kubectl port-forward svc/garage 3900:3900 &
PF=$!
python3 - <<'EOF'
import json
from aic_common import storage
from aic_common.contract import Buckets

s3 = storage.get_s3_client(
    endpoint_url="http://127.0.0.1:3900",
    region_name="garage",
    aws_access_key_id="GKdeadbeefdeadbeefdeadbeefdead",
    aws_secret_access_key="deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
)
key = "h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json"
head = s3.head_object(Bucket=Buckets.MEASUREMENTS, Key=key)
print(json.dumps(storage.get_json(Buckets.MEASUREMENTS, key, client=s3), indent=2))
print("etag:", head["ETag"], "last_modified:", head["LastModified"].isoformat())
EOF
kill $PF
```

**Output:**

```json
{"job_id":"job-61fd278aaf9d4863b4047da5cb17469f","measurement_id":"m-51b9ab431169455e8a466d9db3e81b55","status":"queued"}
```

```json
{"job_id":"job-61fd278aaf9d4863b4047da5cb17469f","measurement_id":"m-51b9ab431169455e8a466d9db3e81b55","status":"completed"}
```

```json
{"measurement_id":"m-51b9ab431169455e8a466d9db3e81b55","source_host":"h1","target_host":"h2","metric":"latency","timestamp":"2026-06-22T10:00:00Z","object_path":"measurements/h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json","status":"stored"}
```

```json
{
  "measurement_id": "m-51b9ab431169455e8a466d9db3e81b55",
  "source_host": "h1",
  "target_host": "h2",
  "metric": "latency",
  "values": [
    10.0,
    11.0,
    13.0,
    12.0,
    15.0
  ],
  "timestamp": "2026-06-22T10:00:00Z"
}
```

```text
etag: "eb3ac9c8fde50b63690ba89090830767" last_modified: 2026-11-26T19:28:46+00:00
```

**Explanation:**
After submitting a Workflow A measurement, `measurement-api` immediately answers `202` with `status: queued`. The Storage Function persists the normalized raw JSON at `measurements/h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json` in Garage, records measurement metadata in Redis (`status: stored`), and marks the job `completed` without emitting an analytics event.

---

## 2. Raw-Object Part of the Idempotency Test (`#186`)

**Command:**

```bash
# Forward Knative Broker ingress locally and replay the same measurement.created CloudEvent twice
kubectl port-forward -n knative-eventing svc/broker-ingress 8091:80 &
PF_B=$!

for attempt in 1 2; do
  curl -i -s -X POST http://127.0.0.1:8091/default/default \
    -H "Host: broker-ingress.knative-eventing.svc.cluster.local" \
    -H "ce-specversion: 1.0" \
    -H "ce-id: replay-m-51b9ab431169455e8a466d9db3e81b55" \
    -H "ce-type: measurement.created" \
    -H "ce-source: /measurement-api" \
    -H "Content-Type: application/json" \
    -d '{
      "job_id": "job-61fd278aaf9d4863b4047da5cb17469f",
      "measurement_id": "m-51b9ab431169455e8a466d9db3e81b55",
      "timestamp": "2026-06-22T10:00:00Z",
      "payload": {
        "source_host": "h1",
        "target_host": "h2",
        "metric": "latency",
        "values": [10, 11, 13, 12, 15]
      },
      "analyze_after": false
    }'
  sleep 2
done
kill $PF_B

# Verify object key, count, ETag, and LastModified in Garage, plus job status and Storage logs
kubectl port-forward svc/garage 3900:3900 &
PF_G=$!
python3 - <<'EOF'
from aic_common import storage
from aic_common.contract import Buckets

s3 = storage.get_s3_client(
    endpoint_url="http://127.0.0.1:3900",
    region_name="garage",
    aws_access_key_id="GKdeadbeefdeadbeefdeadbeefdead",
    aws_secret_access_key="deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
)
prefix = "h1-h2/m-51b9ab431169455e8a466d9db3e81b55"
objs = [(o["Key"], o["Size"]) for o in s3.list_objects_v2(Bucket=Buckets.MEASUREMENTS, Prefix=prefix).get("Contents", [])]
head = s3.head_object(Bucket=Buckets.MEASUREMENTS, Key=f"{prefix}.json")
print("objects matching prefix:", objs)
print("etag_after:", head["ETag"], "last_modified_after:", head["LastModified"].isoformat())
EOF
kill $PF_G

curl -s http://127.0.0.1:8090/jobs/job-61fd278aaf9d4863b4047da5cb17469f \
  -H "Host: measurement-api.default.example.com"
kubectl logs -l serving.knative.dev/service=storage-function -c user-container --tail=12
```

**Output:**

```text
Replay #1 ce-id=replay-m-51b9ab431169455e8a466d9db3e81b55 -> HTTP 202
Replay #2 ce-id=replay-m-51b9ab431169455e8a466d9db3e81b55 -> HTTP 202
```

```text
objects matching prefix: [('h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json', 198)]
etag_after: "eb3ac9c8fde50b63690ba89090830767" last_modified_after: 2026-11-26T19:28:46+00:00
```

```json
{"job_id":"job-61fd278aaf9d4863b4047da5cb17469f","measurement_id":"m-51b9ab431169455e8a466d9db3e81b55","status":"completed"}
```

```text
2026-11-26 19:28:46,788 INFO aic-events: Received event id=772e7624-ae87-47ad-adc2-93bc99e89687 type=measurement.created source=/measurement-api job_id=job-61fd278aaf9d4863b4047da5cb17469f
2026-11-26 19:28:46,929 INFO storage-function: Stored raw measurement m-51b9ab431169455e8a466d9db3e81b55 at measurements/h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json for job_id=job-61fd278aaf9d4863b4047da5cb17469f
2026-11-26 19:28:46,930 INFO storage-function: Job job-61fd278aaf9d4863b4047da5cb17469f completed (store-only) for measurement m-51b9ab431169455e8a466d9db3e81b55
INFO:     10.244.0.6:0 - "POST / HTTP/1.1" 204 No Content
2026-11-26 19:28:47,436 INFO aic-events: Received event id=replay-m-51b9ab431169455e8a466d9db3e81b55 type=measurement.created source=/measurement-api job_id=job-61fd278aaf9d4863b4047da5cb17469f
2026-11-26 19:28:47,439 INFO storage-function: Raw measurement m-51b9ab431169455e8a466d9db3e81b55 already exists at measurements/h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json for job_id=job-61fd278aaf9d4863b4047da5cb17469f
2026-11-26 19:28:47,439 INFO storage-function: Job job-61fd278aaf9d4863b4047da5cb17469f completed (store-only) for measurement m-51b9ab431169455e8a466d9db3e81b55
INFO:     10.244.0.6:0 - "POST / HTTP/1.1" 204 No Content
2026-11-26 19:28:49,450 INFO aic-events: Received event id=replay-m-51b9ab431169455e8a466d9db3e81b55 type=measurement.created source=/measurement-api job_id=job-61fd278aaf9d4863b4047da5cb17469f
2026-11-26 19:28:49,453 INFO storage-function: Raw measurement m-51b9ab431169455e8a466d9db3e81b55 already exists at measurements/h1-h2/m-51b9ab431169455e8a466d9db3e81b55.json for job_id=job-61fd278aaf9d4863b4047da5cb17469f
2026-11-26 19:28:49,454 INFO storage-function: Job job-61fd278aaf9d4863b4047da5cb17469f completed (store-only) for measurement m-51b9ab431169455e8a466d9db3e81b55
INFO:     10.244.0.6:0 - "POST / HTTP/1.1" 204 No Content
```

**Explanation:**
Because `storage_function` derives the deterministic key `h1-h2/<measurement_id>.json` and checks `storage.exists(...)` before calling `put_json`, replaying the `measurement.created` CloudEvent twice does not overwrite the raw object or create a second copy: the object key, size (`198` bytes), `ETag` (`"eb3ac9c8fde50b63690ba89090830767"`), and `LastModified` (`2026-11-26T19:28:46+00:00`) remain identical, and the job stays in `completed`.
