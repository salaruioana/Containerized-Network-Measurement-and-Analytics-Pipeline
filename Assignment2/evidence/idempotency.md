# Test Section: Idempotency

Collected on Nov 29, 2026. This section verifies that repeated analyses of the same stored measurement use the same report ID and that the report retrieved through the API corresponds to the latest analysis job.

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