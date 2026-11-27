"""Read-only lateness reconciler: every step whose resume time has passed must have resumed within the SLO."""


def late_steps(steps, resumed_at, now, slo_s=60.0):
    out = {"L_due_not_resumed": [], "L_resumed_late": [], "ok": [], "not_due": []}
    for s in steps:
        if s["due"] > now:
            out["not_due"].append(s["id"]); continue
        r = resumed_at.get(s["id"])
        if r is None:
            (out["L_due_not_resumed"] if now - s["due"] > slo_s else out["ok"]).append(s["id"])
        elif r - s["due"] > slo_s:
            out["L_resumed_late"].append(s["id"])
        else:
            out["ok"].append(s["id"])
    return out


def first_alert_time(steps, resumed_at_fn, start, end, every_s=60.0, slo_s=60.0, threshold=1):
    """Run the reconciler every minute; return the first time it reports >= threshold overdue steps."""
    t = start
    while t <= end:
        if len(late_steps(steps, resumed_at_fn(t), t, slo_s)["L_due_not_resumed"]) >= threshold:
            return t
        t += every_s
    return None
