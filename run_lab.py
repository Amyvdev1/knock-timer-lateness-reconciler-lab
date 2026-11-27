import json
from model import make_workload, run_publisher
from reconcile import late_steps, first_alert_time

H = 4 * 3600.0; POISON = 1800.0; FIX = POISON + 3 * 3600 + 13 * 60     # onset +3h13m, as in the write-up (11:29 -> 14:42 ET)
steps = make_workload(3000, H, seed=1123, poison_at=POISON)
res = {"workload": {"delayed_steps": 3000, "horizon_h": 4, "poison_payload_bytes": 300 * 1024, "poison_due_s": POISON}}
rep = run_publisher(steps, H, "as_reported", tick_s=5.0, fix_at=FIX)
lat = [rep["resumed_at"][s["id"]] - s["due"] for s in steps if s["id"] in rep["resumed_at"] and s["id"] != "wr_poison"]
res["as_reported"] = {"steps_resumed_late_over_60s": sum(l > 60 for l in lat), "max_lateness_min": round(max(lat) / 60, 1),
                      "dead_lettered": len(rep["dlq"])}
g = run_publisher(steps, H, "guarded", tick_s=5.0)
glat = [g["resumed_at"][s["id"]] - s["due"] for s in steps if s["id"] in g["resumed_at"]]
res["guarded"] = {"steps_resumed_late_over_60s": sum(l > 60 for l in glat), "max_lateness_s": round(max(glat), 1),
                  "dead_lettered": [d["id"] for d in g["dlq"]]}
# Detection: reconciler every 60 s over the as_reported timeline (resumed_at filtered to what was known at time t).
alert = first_alert_time(steps, lambda t: {k: v for k, v in rep["resumed_at"].items() if v <= t}, POISON, FIX, 60.0, 60.0, threshold=5)
res["detection"] = {"reconciler_first_alert_after_onset_s": None if alert is None else round(alert - POISON),
                    "write_up_customer_report_after_onset_min": 161}
json.dump(res, open("results/measurements.json", "w"), indent=2); print(json.dumps(res, indent=2))
