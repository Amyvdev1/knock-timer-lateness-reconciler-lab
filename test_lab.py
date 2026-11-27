import unittest
from model import make_workload, run_publisher, send_batch, BatchTooLarge, MAX_BATCH_BYTES
from reconcile import late_steps


class KnockTimer(unittest.TestCase):
    def test_oversize_payload_blocks_everything_behind_it_as_reported(self):
        steps = make_workload(200, 600, seed=1, poison_at=100)
        r = run_publisher(steps, 600, "as_reported")
        after = [s for s in steps if s["due"] > 100 and s["id"] != "wr_poison"]
        self.assertTrue(after); self.assertTrue(all(s["id"] not in r["resumed_at"] for s in after))
        self.assertGreater(len(late_steps(steps, r["resumed_at"], 600)["L_due_not_resumed"]), 0)

    def test_guarded_isolates_poison_and_keeps_others_on_time(self):
        steps = make_workload(200, 600, seed=1, poison_at=100)
        r = run_publisher(steps, 600, "guarded")
        rep = late_steps(steps, r["resumed_at"], 600)
        self.assertEqual([d["id"] for d in r["dlq"]], ["wr_poison"])
        self.assertEqual(rep["L_due_not_resumed"], ["wr_poison"])  # still reported: dead-lettered work is not silently 'fine'

    def test_negative_not_yet_due_is_not_late(self):
        rep = late_steps([{"id": "a", "due": 500, "bytes": 1}], {}, now=100)
        self.assertEqual(rep["not_due"], ["a"]); self.assertEqual(rep["L_due_not_resumed"], [])

    def test_negative_on_time_resume_not_flagged(self):
        rep = late_steps([{"id": "a", "due": 100, "bytes": 1}], {"a": 110}, now=1000)
        self.assertEqual(rep["ok"], ["a"])

    def test_batch_limit_enforced(self):
        with self.assertRaises(BatchTooLarge):
            send_batch([], [{"bytes": MAX_BATCH_BYTES + 1}])


if __name__ == "__main__":
    unittest.main()
