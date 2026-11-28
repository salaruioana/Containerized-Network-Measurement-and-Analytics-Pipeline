# Report

`report.md` is the frame of the report: title, architecture, the shared chapters and one slot per
component section and test section. Each owner writes their own file, and the build pulls the files
into the slots. Nobody needs to edit `report.md` to add their part.

The assignment grades every test on the evidence in the report, not on the claim, and a report
that is not traceable and readable can score 0.

## Who writes what

| Slot | File | Owner |
|---|---|---|
| 2.1 Measurement API | `docs/measurement-api-report-section.md` | Yaron |
| 2.2 Storage Function | `docs/storage-function-section.md` | Sebastian |
| 2.3 Analytics Function | `docs/analytics-function-section.md` | Attila |
| 2.4 Report Function | `docs/report-function-section.md` | Ioana |
| 2.5 Error Logger Function | `docs/error-logger-function-section.md` | Ioana |
| 2.6 Platform and Deployment | `docs/deployment-section.md` | Oliver |
| 4.2 Deployment | `evidence/deployment.md` | Oliver |
| 4.3 Workflows A–C | `evidence/workflows.md`, plus part 1 of `evidence/raw-object-evidence.md` | Yaron, Sebastian |
| 4.4 Eventing trace | `evidence/eventing-trace.md` | Attila |
| 4.5 Garage and Redis | `evidence/garage-and-redis.md` | Sebastian |
| 4.6 Idempotency | `evidence/idempotency.md`, plus part 2 of `evidence/raw-object-evidence.md` | Ioana, Sebastian |
| 4.7 Scale-to-zero and cold start | `evidence/scale-to-zero.md` | Attila |

Chapters 1, 3, 4.1, 5 and 6 and the final assembly are Oliver's.

## File layout

- The first line is a `#` title. The build drops it, because the slot in `report.md` already has
  the heading and the number.
- Sections inside the file start at `##` and go down from there. The build shifts them under the
  slot, so `##` becomes `####` in chapter 4.
- `#` lines inside fenced code blocks (shell comments) are left alone.
- Images go into `docs/report/img/` and are linked relative to your own file, for example
  `![Pods at zero](../docs/report/img/scale-to-zero-pods.png)` from `evidence/`.

## Evidence format

Every evidence item has the same three parts, as in `evidence/garage-and-redis.md`:

````markdown
## 3. Bucket listing without CSV objects

**Command:**

```bash
MSYS_NO_PATHCONV=1 kubectl exec deploy/garage -- /garage bucket list
```

**Output:**

```text
ID                Created     Global aliases  Local aliases
2b5c…             2026-11-26  measurements
9a1e…             2026-11-26  reports
```

**Explanation:** both buckets exist with global aliases, and neither holds a CSV object, because
the API renders CSV on read.
````

- **Command:** exactly as it was run, including port-forwards and the `Host` header.
- **Output:** unedited. Shorten long output with `…`, but never change a value.
- **Explanation:** one or two sentences on what the output proves, tied to the requirement.
- Keep ids consistent within a section, so a reader can follow one `job_id` from the request to the
  logs, the Redis hash and the object.

## Build

From `Assignment2/`:

```bash
pip install markdown
python docs/report/build_report.py          # print-ready HTML, then print it to report.pdf
python docs/report/build_report.py --pdf    # report.pdf directly (pip install playwright && playwright install chromium)
```

Every build lists the slots whose file is still missing and the chapters still marked
**Open**. The PDF shows a missing file as a highlighted "Missing" line, so a gap cannot slip
through.
