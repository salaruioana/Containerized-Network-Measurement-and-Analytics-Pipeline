# Test Section: Garage and Redis (`#180`)

Evidence collected against the live Minikube + Knative cluster (`measurement-api`, `storage-function`, `analytics-function`, `report-function`, `redis`, `garage`), formatted as **command**, **output**, and **short explanation**.

---

## 1. Downloaded Raw Measurement JSON Object (`measurements` bucket)

**Command:**

```bash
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
print(json.dumps(storage.get_json(Buckets.MEASUREMENTS, "h1-h2/m-4bc6ed6242ba45348f348b53b675ab84.json", client=s3), indent=2))
EOF
kill $PF
```

**Output:**

```json
{
  "measurement_id": "m-4bc6ed6242ba45348f348b53b675ab84",
  "source_host": "h1",
  "target_host": "h2",
  "metric": "latency",
  "values": [
    17.0,
    7.2,
    15.8,
    11.7,
    8.4,
    35.1,
    5.4,
    31.6,
    36.1,
    23.2
  ],
  "timestamp": "2026-11-26T19:12:25Z",
  "unit": "ms",
  "packets_sent": 10,
  "packets_received": 10
}
```

**Explanation:**
The Storage Function normalizes the incoming `measurement.created` payload and stores it once under the deterministic key `<source_host>-<target_host>/<measurement_id>.json` in the `measurements` bucket. Job-specific fields (`job_id`, `analysis`, `threshold_ms`) are excluded so the raw measurement remains immutable and reusable across Workflow C re-analyses.

---

## 2. Downloaded Report JSON Object (`reports` bucket)

**Command:**

```bash
# First request CSV representation via the Measurement API to confirm CSV is not persisted in Garage
curl -i "http://127.0.0.1:8090/reports/r-4bc6ed6242ba45348f348b53b675ab84?format=csv" \
  -H "Host: measurement-api.default.example.com"

# Download the stored JSON object from Garage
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
print(json.dumps(storage.get_json(Buckets.REPORTS, "r-4bc6ed6242ba45348f348b53b675ab84.json", client=s3), indent=2))
EOF
kill $PF
```

**Output:**

```text
HTTP/1.1 200 OK
Content-Type: text/csv; charset=utf-8

measurement_id,metric,unit,sample_count,average_latency_ms,min_latency_ms,max_latency_ms,jitter_ms,packet_loss_percent,threshold_ms,anomaly_detected,quality
m-4bc6ed6242ba45348f348b53b675ab84,latency,ms,10,19.2,5,36,14.0,0.0,30,true,critical
```

```json
{
  "report_id": "r-4bc6ed6242ba45348f348b53b675ab84",
  "job_id": "job-382429608dac42da9228b3bd45941b7e",
  "measurement_id": "m-4bc6ed6242ba45348f348b53b675ab84",
  "measurement_timestamp": "2026-11-26T19:12:25Z",
  "generated_at": "2026-11-26T19:12:29.348421+00:00",
  "result": {
    "measurement_id": "m-4bc6ed6242ba45348f348b53b675ab84",
    "metric": "latency",
    "unit": "ms",
    "sample_count": 10,
    "average_latency_ms": 19.2,
    "min_latency_ms": 5,
    "max_latency_ms": 36,
    "jitter_ms": 14.0,
    "packet_loss_percent": 0.0,
    "threshold_ms": 30,
    "anomaly_detected": true,
    "quality": "critical"
  }
}
```

**Explanation:**
The Report Function derives `report_id` from `measurement_id` (`m-4bc6ed6242ba45348f348b53b675ab84` → `r-4bc6ed6242ba45348f348b53b675ab84`) and stores one JSON report embedding the `result` computed by the Analytics Function. CSV is rendered dynamically on read by `measurement-api` (`?format=csv`) and is never written to Garage.

---

## 3. Garage Bucket Listing & Verification of No CSV Objects

**Command:**

```bash
kubectl exec deploy/garage -- /garage bucket list
kubectl exec deploy/garage -- /garage bucket info bb1a1cd91d11cdab
kubectl exec deploy/garage -- /garage bucket info 3c7108d5d765019b
```

```bash
# List object keys via S3 API and count *.csv keys in reports
kubectl port-forward svc/garage 3900:3900 &
PF=$!
python3 - <<'EOF'
from aic_common import storage
from aic_common.contract import Buckets

s3 = storage.get_s3_client(
    endpoint_url="http://127.0.0.1:3900",
    region_name="garage",
    aws_access_key_id="GKdeadbeefdeadbeefdeadbeefdead",
    aws_secret_access_key="deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
)
meas_keys = [o["Key"] for o in s3.list_objects_v2(Bucket=Buckets.MEASUREMENTS).get("Contents", [])]
report_keys = [o["Key"] for o in s3.list_objects_v2(Bucket=Buckets.REPORTS).get("Contents", [])]
print("measurements objects:", len(meas_keys), "sample:", meas_keys[:3])
print("reports objects:", len(report_keys), "sample:", report_keys[:3])
print("csv objects in reports:", len([k for k in report_keys if k.lower().endswith(".csv")]))
EOF
kill $PF
```

**Output:**

```text
ID                Created     Global aliases  Local aliases
bb1a1cd91d11cdab  2026-11-26  measurements    
3c7108d5d765019b  2026-11-26  reports         
```

```text
==== BUCKET INFORMATION ====
Bucket:          bb1a1cd91d11cdab43f64cc688285e9e356f6c9d3df5f8f6f25cddac0d045f73
Created:         2026-11-26 19:04:51.777 +00:00

Size:            17.1 kB (16.7 KiB)
Objects:         60

Website access:  false

Global alias:    measurements

==== KEYS FOR THIS BUCKET ====
Permissions  Access key                                          Local aliases
RWO          GKdeadbeefdeadbeefdeadbeefdead  default access key  
```

```text
==== BUCKET INFORMATION ====
Bucket:          3c7108d5d765019bc17592371c99524fb8111769e5c36ecffc270fce15b7a8ff
Created:         2026-11-26 19:04:51.841 +00:00

Size:            17.0 kB (16.6 KiB)
Objects:         30

Website access:  false

Global alias:    reports

==== KEYS FOR THIS BUCKET ====
Permissions  Access key                                          Local aliases
RWO          GKdeadbeefdeadbeefdeadbeefdead  default access key  
```

```text
measurements objects: 60 sample: ['h1-h2/m-0a341a333a8a44ebbf0d5909101a0561.json', 'h1-h2/m-3d62f399e2d24f92909ce0ae82787868.json', 'h1-h2/m-3f7d9a6cc9974e62af46d34acbecb4a5.json']
reports objects: 30 sample: ['r-0a341a333a8a44ebbf0d5909101a0561.json', 'r-0c1996f5c93046dfbcc9a2b83ae432ad.json', 'r-21a7b590b0104480bcf7422b13f3d4f9.json']
csv objects in reports: 0
```

**Explanation:**
After running 30 Workflow A measurements (storage-only) and 30 Workflow B measurements (store-and-analyze), `measurements` holds 60 raw JSON objects and `reports` holds 30 JSON report objects. Even after querying `?format=csv` through the API, the `reports` bucket contains `0` CSV objects.

---

## 4. Redis Job Hashes (`job:*`)

**Command:**

```bash
kubectl exec deploy/redis -- redis-cli CONFIG GET appendonly
kubectl exec deploy/redis -- redis-cli KEYS "job:*"
kubectl exec deploy/redis -- redis-cli HGETALL job:job-382429608dac42da9228b3bd45941b7e
```

**Output:**

```text
appendonly
yes
```

```text
(60 keys total; first 5 shown)
job:job-031ec29054d14d07b6d3301c02ec00df
job:job-0388451f4e5a44bc92fb7f77b28e85fc
job:job-040b88257f4740c6928137216147e221
job:job-042a807334664aefb44579045987ac06
job:job-08d2ad29c5224dd9960db2857b2bc891
```

```text
measurement_id
m-4bc6ed6242ba45348f348b53b675ab84
status
completed
report_id
r-4bc6ed6242ba45348f348b53b675ab84
```

**Explanation:**
Redis runs with append-only persistence (`appendonly: yes`) on a persistent volume. Each `job:*` hash stores only `measurement_id`, `status`, and (when analyzed) `report_id`—it never duplicates the analytics `result` in Redis; `GET /jobs/{job_id}` joins `result` from Garage on read.

---

## 5. Redis Measurement Hashes (`meas:*`)

**Command:**

```bash
kubectl exec deploy/redis -- redis-cli KEYS "meas:*"
kubectl exec deploy/redis -- redis-cli HGETALL meas:m-4bc6ed6242ba45348f348b53b675ab84
```

**Output:**

```text
(60 keys total; first 5 shown)
meas:m-0a341a333a8a44ebbf0d5909101a0561
meas:m-0c1996f5c93046dfbcc9a2b83ae432ad
meas:m-1a48792cf1554be5a487daaf16a49d47
meas:m-1bb318cdae8e463c83b4f6777c440b01
meas:m-1c9792969de744c9a237f75074a3ae0c
```

```text
source_host
h1
target_host
h2
metric
latency
timestamp
2026-11-26T19:12:25Z
object_key
h1-h2/m-4bc6ed6242ba45348f348b53b675ab84.json
object_path
measurements/h1-h2/m-4bc6ed6242ba45348f348b53b675ab84.json
status
stored
```

**Explanation:**
The Storage Function is the sole writer of `meas:{measurement_id}`, recording all seven metadata fields (`source_host`, `target_host`, `metric`, `timestamp`, `object_key`, `object_path`, `status`) without duplicating the raw sample array in Redis.
