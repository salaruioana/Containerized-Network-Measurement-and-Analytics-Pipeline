# Test Section: Idempotency

§1 was collected on Nov 29, 2026, §2 on Dec 1, 2026. §1 verifies that repeated analyses of the same stored measurement use the same report ID and that the report retrieved through the API belongs to the latest analysis job. §2 delivers the same CloudEvent twice. The raw-object half of the test, a replayed `measurement.created`, follows in the next part.

## 1. Repeated Analysis of the Same Measurement

**Command (Terminal 1 — keep running):**

```powershell
kubectl port-forward -n kourier-system svc/kourier-internal 8080:80
```

**Command (Terminal 2):**

```powershell
$env:API_BASE_URL = "http://127.0.0.1:8080"
$env:API_HOST_HEADER = "measurement-api.default.svc.cluster.local"

python -m pytest .\tests\ -v -k "test_analyzing_twice_keeps_one_report_written_by_the_latest_job"
```

**Output:**

```text
=================== test session starts ====================
platform win32 -- Python 3.13.14, pytest-8.4.2, pluggy-1.7.0
rootdir: D:\Fisiere_Desktop_ASUS\Vienna\Subjects\AIC\Project1\group-05\Assignment2\tests
configfile: pyproject.toml
plugins: anyio-4.16.0
collected 31 items / 30 deselected / 1 selected

tests\test_workflows.py .                             [100%]

============= 1 passed, 30 deselected in 2.81s =====
```

**Explanation:** This black-box integration test verifies idempotent report generation through the deployed Measurement API. It analyzes the same stored measurement twice using separate jobs and confirms that both jobs reference the same report ID. It then retrieves the report through the API and verifies that it belongs to the latest job. This demonstrates that repeated analyses of the same measurement update the report associated with that measurement instead of creating a report with a different ID.

## 2. Duplicate CloudEvent Delivery

The Workflow B job of `evidence/workflows.md` §2.1 (`job-b711bda7…`, measurement `m-1f6f8063…`). `scripts/replay_event.py` builds one `analysis.completed` CloudEvent with that job's ids and result, serializes it once and posts the identical request twice to the Broker ingress. The Garage listing is the same Python snippet before and after, through `kubectl port-forward svc/garage 3900:3900`, with the S3 keys from `pipeline-secrets`.

**Command:**

```bash
kubectl port-forward -n knative-eventing svc/broker-ingress 8081:80 &
kubectl port-forward svc/garage 3900:3900 &
JOB=job-b711bda7d4b24c70ac5472f52a161533
M=m-1f6f8063e27540418560cd1d2235e9f3

kubectl exec deploy/redis -- redis-cli HGETALL job:$JOB
PYTHONPATH=services python3 - "$M" <<'PY'      # run before and after the replay
import sys
from aic_common import storage
from aic_common.contract import Buckets
s3 = storage.get_s3_client(endpoint_url="http://127.0.0.1:3900")
m = sys.argv[1]; r = "r-" + m[2:]
for bucket, needle in ((Buckets.MEASUREMENTS, m), (Buckets.REPORTS, r)):
    keys = [o for o in s3.list_objects_v2(Bucket=bucket).get("Contents", []) if needle in o["Key"]]
    for o in keys:
        print(f"{bucket}: {o['Key']} size={o['Size']} etag={o['ETag']} last_modified={o['LastModified'].isoformat()}")
    print(f"{bucket}: {len(keys)} object(s) for {needle}")
print("generated_at:", storage.get_json(Buckets.REPORTS, storage.report_key(r), client=s3)["generated_at"])
PY

PYTHONPATH=services python3 scripts/replay_event.py analysis.completed \
  --url http://127.0.0.1:8081/default/default --job-id $JOB --measurement-id $M
kubectl logs -l serving.knative.dev/service=report-function -c user-container --tail=-1 | grep $JOB
kubectl exec deploy/redis -- redis-cli HGETALL job:$JOB
```

**Output, before the replay:**

```text
measurement_id
m-1f6f8063e27540418560cd1d2235e9f3
status
completed
report_id
r-1f6f8063e27540418560cd1d2235e9f3
measurements: h1-h2/m-1f6f8063e27540418560cd1d2235e9f3.json size=211 etag="c1f3d98c884e1b82e9f7debe5d5523b0" last_modified=2026-12-01T21:13:12.654000+00:00
measurements: 1 object(s) for m-1f6f8063e27540418560cd1d2235e9f3
reports: r-1f6f8063e27540418560cd1d2235e9f3.json size=539 etag="c6fa6745203e0e7cdfe6f05882aaaeb5" last_modified=2026-12-01T21:13:17.305000+00:00
reports: 1 object(s) for r-1f6f8063e27540418560cd1d2235e9f3
generated_at: 2026-12-01T21:13:17.295889+00:00
```

**Output, the replay:**

```text
Event type: analysis.completed
Event ID:   64f65a76-27fe-4170-a994-3dfa6da998f7
Job ID:     job-b711bda7d4b24c70ac5472f52a161533
Measurement ID: m-1f6f8063e27540418560cd1d2235e9f3
Broker URL: http://127.0.0.1:8081/default/default
Sending the same event twice...
Attempt 1: HTTP 202
Attempt 2: HTTP 202
Replay completed. Both requests used event ID 64f65a76-27fe-4170-a994-3dfa6da998f7.
```

**Output, the Report Function log for the job** (the first event is the original delivery from the analytics function):

```text
2026-12-01 21:13:17,053 INFO aic-events: Received event id=8f7b395d-a0a5-491e-aaf8-22ccc440bf00 type=analysis.completed source=/analytics-function job_id=job-b711bda7d4b24c70ac5472f52a161533
2026-12-01 21:13:17,307 INFO report-function: Stored report r-1f6f8063e27540418560cd1d2235e9f3 for job job-b711bda7d4b24c70ac5472f52a161533
2026-12-01 21:13:17,308 INFO report-function: Job job-b711bda7d4b24c70ac5472f52a161533 completed with report r-1f6f8063e27540418560cd1d2235e9f3 (event id=8f7b395d-a0a5-491e-aaf8-22ccc440bf00)
2026-12-01 21:13:20,602 INFO aic-events: Received event id=64f65a76-27fe-4170-a994-3dfa6da998f7 type=analysis.completed source=/analytics-function job_id=job-b711bda7d4b24c70ac5472f52a161533
2026-12-01 21:13:20,607 INFO report-function: Stored report r-1f6f8063e27540418560cd1d2235e9f3 for job job-b711bda7d4b24c70ac5472f52a161533
2026-12-01 21:13:20,607 INFO report-function: Job job-b711bda7d4b24c70ac5472f52a161533 completed with report r-1f6f8063e27540418560cd1d2235e9f3 (event id=64f65a76-27fe-4170-a994-3dfa6da998f7)
2026-12-01 21:13:20,616 INFO aic-events: Received event id=64f65a76-27fe-4170-a994-3dfa6da998f7 type=analysis.completed source=/analytics-function job_id=job-b711bda7d4b24c70ac5472f52a161533
2026-12-01 21:13:20,623 INFO report-function: Stored report r-1f6f8063e27540418560cd1d2235e9f3 for job job-b711bda7d4b24c70ac5472f52a161533
2026-12-01 21:13:20,624 INFO report-function: Job job-b711bda7d4b24c70ac5472f52a161533 completed with report r-1f6f8063e27540418560cd1d2235e9f3 (event id=64f65a76-27fe-4170-a994-3dfa6da998f7)
```

(Each delivery also logs `Successfully processed event id=…`, left out here.)

**Output, after the replay:**

```text
measurement_id
m-1f6f8063e27540418560cd1d2235e9f3
status
completed
report_id
r-1f6f8063e27540418560cd1d2235e9f3
measurements: h1-h2/m-1f6f8063e27540418560cd1d2235e9f3.json size=211 etag="c1f3d98c884e1b82e9f7debe5d5523b0" last_modified=2026-12-01T21:13:12.654000+00:00
measurements: 1 object(s) for m-1f6f8063e27540418560cd1d2235e9f3
reports: r-1f6f8063e27540418560cd1d2235e9f3.json size=539 etag="4b625eb3dc552eed7b37cb597ee7ce22" last_modified=2026-12-01T21:13:20.622000+00:00
reports: 1 object(s) for r-1f6f8063e27540418560cd1d2235e9f3
generated_at: 2026-12-01T21:13:20.617248+00:00
```

**Explanation:** The Report Function received the event `64f65a76…` twice and handled both deliveries the same way. It derives the key from the measurement id, so both wrote `r-1f6f8063….json` again, the key of the original report: the `reports` bucket still holds exactly one object for this measurement, with the same size. Only its ETag and `generated_at` changed, because each write records a new generation time; the report is overwritten in place, never duplicated. The job keeps `status completed` and the same `report_id`: completing a job that is already completed with the same report is allowed, so the duplicate neither fails nor regresses the job. The raw object is untouched (same ETag and modification time) and still the only one for the measurement. Both Broker answers were `202`, so nothing was retried.
