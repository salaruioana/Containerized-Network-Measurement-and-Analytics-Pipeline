# Use of AI in this exercise

We used an AI chat assistants (e.g. Claude by Anthropic) as a support tool while building the
pipeline. The design decisions, the code we hand in and the evidence are our own
responsibility: every suggestion was reviewed, adapted where needed and tested by the team
before it was merged, and every member can explain the system.

## What we used it for

| Use | Examples |
|---|---|
| Creating GitLab issues from the assignment | The assignment and our division of work (`documentation/roles.md`) were turned into 57 issues with tasks, "done when" criteria and dependencies. We reviewed, assigned and adjusted them in GitLab. |
| Drafts and code snippets | Snippets for id generation and the gateway endpoints; the fix for the report service unit tests after the switch to the shared Redis helper; dropping messages for jobs that do not exist; drafts of `tests/test_workflows.py`, `scripts/collect_evidence.sh` and `scripts/get_object.py`, and of sections of `documentation/INTERFACES.md` and the README; a first draft of the report (`documentation/report/report.md` → `report.pdf`), written from our evidence files, which we checked against the evidence and edited. |
| Checking for logical errors | Reviews of the code against the assignment and `CONTRACT.md`. Findings we fixed: a store-only request that carried an `analysis` field was analyzed anyway; a fractional `threshold_ms` was accepted by the gateway but failed in analytics; the report tests broke after the Redis refactoring; a message for a missing job was requeued forever. |
| Suggestions for test cases | Analytics edge cases (single sample, missing packet counts, threshold boundaries); end-to-end checks for Workflows B and C with the assignment's numbers; the CSV format; a second analysis of the same measurement; failure drills (broker down, Garage down, crash before the ack). |
| Q&A on technologies and architecture design | For example: why UUIDs need no coordination between gateway replicas and what an id collision would do; at-least-once delivery and idempotency; what the optional `errors` bucket is for; why `Recreate` instead of a rolling update for `ReadWriteOnce` volumes. |

## How we worked with it

- All outputs in `evidence/` come from
  our own runs of the stack on Docker Compose and Minikube.
- Generated code went through the same reviews and tests as our own code.
  Where a suggestion conflicted with `CONTRACT.md` or the assignment, the assignment won.
- We shared the repository, the assignment and the issue list. The repository contains only
  the demo credentials from `.env.example`, no real secrets and no personal data.
