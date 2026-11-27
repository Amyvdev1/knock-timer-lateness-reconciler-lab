"""Model of the timer-service failure in Knock's public write-up of the 23 Nov 2026 incident
('Paused workflow runs not resuming at expected times'). Not Knock code.

A sequential publisher moves due resumes into an SQS-like queue in batches. The queue rejects a
batch over MAX_BATCH_BYTES (SQS: 10 messages, 256 KiB total per SendMessageBatch). As reported, one
customer payload made a batch oversize; the publisher retried the same batch forever and every
later resume waited behind it (head-of-line blocking).
"""
import random

MAX_BATCH_MSGS, MAX_BATCH_BYTES = 10, 256 * 1024


class BatchTooLarge(Exception):
    pass


def send_batch(queue, batch):
    if len(batch) > MAX_BATCH_MSGS or sum(m["bytes"] for m in batch) > MAX_BATCH_BYTES:
        raise BatchTooLarge()
    queue.extend(batch)


def make_workload(n, horizon_s, seed, poison_at=None):
    rng = random.Random(seed)
    steps = [{"id": f"wr_{i:05d}", "due": rng.uniform(0, horizon_s), "bytes": rng.randint(500, 24_000)} for i in range(n)]
    steps.sort(key=lambda s: s["due"])
    if poison_at is not None:
        steps.append({"id": "wr_poison", "due": poison_at, "bytes": 300 * 1024}); steps.sort(key=lambda s: s["due"])
    return steps


def run_publisher(steps, horizon_s, mode, tick_s=1.0, fix_at=None):
    """mode 'as_reported': count-based batches, retry the same failing batch.
       mode 'guarded': byte-aware batching; a single message over the limit goes to a dead-letter list."""
    queue, dlq, resumed_at, i, t = [], [], {}, 0, 0.0
    while t <= horizon_s:
        due = [s for s in steps[i:] if s["due"] <= t]
        while due:
            if mode == "as_reported":
                batch = due[:MAX_BATCH_MSGS]
            else:
                batch, size = [], 0
                for s in due:
                    if s["bytes"] > MAX_BATCH_BYTES and not batch:
                        batch = None; break
                    if len(batch) == MAX_BATCH_MSGS or size + s["bytes"] > MAX_BATCH_BYTES:
                        break
                    batch.append(s); size += s["bytes"]
                if batch is None:
                    dlq.append(due[0]); i += 1; due = due[1:]; continue
            try:
                send_batch(queue, batch)
            except BatchTooLarge:
                if fix_at is not None and t >= fix_at:      # operator lowers batch size (the incident workaround)
                    for s in batch:
                        if s["bytes"] > MAX_BATCH_BYTES: dlq.append(s)
                        else: queue.append(s)
                    i += len(batch); due = due[len(batch):]
                    for s in batch: resumed_at.setdefault(s["id"], t)
                    continue
                break                                       # head-of-line: nothing after this batch moves this tick
            for s in batch: resumed_at[s["id"]] = t
            i += len(batch); due = due[len(batch):]
        t += tick_s
    return {"queue": queue, "dlq": dlq, "resumed_at": resumed_at}
