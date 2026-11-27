# Delayed-step lateness reconciler lab for Knock's timer path

Independent engineering lab by Amy Villa. **Not affiliated with or endorsed by Knock.** It cites public issues and status updates by link; the reporters and maintainers did that work, and this repository does not claim to have discovered any of it. The goal is the fix side: reconciliation, safe repair and regression tests.

> **This is a model, not Knock's product.** The code here re-creates the failure path *as it is described in the public sources below*, plus a read-only reconciler and a guarded alternative. Nothing in this repository was run against Knock's code, service, API or infrastructure. Numbers below are measurements of this model, not of Knock.

## The problem (public sources, checked 27 Nov 2026)

| What the source describes | Source | Date (UTC) | Status on 27 Nov 2026 |
|---|---|---|---|
| Incident 'Paused workflow runs not resuming at expected times': timer service issue; delays, batches, wait-for-event and schedules affected | [link](https://status.knock.app/incidents/01M84XNF8XQ7PTVNZ85SCY83GE) | 2026-11-23 | RESOLVED |
| Published write-up: an oversize customer payload broke the SQS batch byte limit; the sequential publisher was head-of-line blocked from 11:29 AM to 2:42 PM ET; first signal was a customer report at 2:10 PM; monitoring gaps named and fixed; 'no scheduled work was dropped' | [link](https://status.knock.app/incidents/01M84XNF8XQ7PTVNZ85SCY83GE/write-up) | 2026-11-23 | Write-up published; fix shipped |

One oversize payload stopped every delayed step for every customer for about 3 hours 13 minutes. Knock's own write-up says the first signal was a customer report, 161 minutes after onset.

## What this lab models
A sequential publisher that moves due resumes into an SQS-like queue that enforces 10 messages and 256 KiB per batch: as reported (count-based batches, retry the same failing batch) vs. guarded (byte-aware batches, a single oversize message to a DLQ). A read-only lateness reconciler runs every 60 s over the timeline.

Approach, in three parts (the same pattern as the [Inngest Run Integrity Auditor](https://github.com/Amyvdev1/inngest-run-integrity-audit)):
1. **Reproduce** the described failure deterministically (seeded, no network beyond 127.0.0.1).
2. **Reconcile** read-only: compare what was accepted or promised with what actually happened, and sort every item into named buckets.
3. **Repair safely** where it applies: a deduplicated plan pinned to a SHA-256 digest, approved by someone other than the proposer, with an expiry, and idempotent when applied again.

## Run it
Requirements: Python 3.10 or newer. Standard library only; nothing to install. No credentials, accounts or containers.

```bash
python3 -m unittest -v && python3 run_lab.py
```
Outputs land in `results/` (`test-output.txt`, `run-output.txt`, `measurements.json`). The committed copies are from the run on 27 Nov 2026.

## Measured results (this model, 27 Nov 2026)
- 10/10 tests pass (2 negative: not-yet-due step not late, on-time resume not flagged; the guarded test also checks the dead-lettered step is still reported, not silently 'fine'; plus 5 approval negative tests).
- 3,000 delayed steps over 4 h with one 300 KiB payload, and the operator workaround applied at +3 h 13 min as in the write-up: as reported, 2,407 steps resumed more than 60 s late, worst 193 min. Guarded: 0 late, worst 5 s (one tick), and the oversize step dead-lettered.
- Detection: the reconciler (threshold 5 overdue steps, SLO 60 s) alerted 120 s after onset, against 161 min to the first customer report in the write-up.

## Tests, including negative tests
10 tests in total. Negative tests (things that must **not** be flagged, or must be refused):
- `test_approval.py`: test_self_approval_refused
- `test_approval.py`: test_tampered_plan_refused
- `test_approval.py`: test_expired_approval_refused
- `test_approval.py`: test_reapply_is_noop
- `test_lab.py`: test_negative_not_yet_due_is_not_late
- `test_lab.py`: test_negative_on_time_resume_not_flagged

## NOT TESTED
- Not run against Knock's notification engine, timer service or AWS SQS.
- Workload sizes and payload distribution are assumptions; the 120 s detection time depends on the chosen SLO and threshold.
- Not run against Knock's product, staging or production in any form.

## Related work
- [Inngest Run Integrity Auditor](https://github.com/Amyvdev1/inngest-run-integrity-audit): the same reconcile-and-safe-replay pattern, measured against a real self-hosted Inngest server ([case study](https://amy-villa-signal-gallery.vercel.app/projects/inngest-run-integrity-audit)).

## License
MIT. See `LICENSE`.
