import json
import unittest

from ofd_lock_reclaim.chaos import run_full_chaos


class ChaosAcceptanceTests(unittest.TestCase):
    def test_full_attack_scenario_passes_all_invariants(self):
        report = run_full_chaos()
        report.raise_if_failed()
        self.assertTrue(report.ok)
        self.assertLessEqual(report.max_recovery_seconds, 3.0)
        self.assertTrue(report.validation.ok)
        self.assertEqual(len(report.phases), 6)
        for phase in report.phases:
            self.assertTrue(phase.ok, phase.name)
        for recovery in report.recovery:
            self.assertTrue(recovery.stable)
            self.assertLessEqual(recovery.elapsed_seconds, 3.0)
        serialized = json.dumps(report.to_dict(), ensure_ascii=False)
        self.assertIn("descriptor-reference-accounting", serialized)
        self.assertIn("upgrade-exit-single-wake", serialized)

    def test_scenario_is_repeatable_with_fresh_coordinator(self):
        first = run_full_chaos()
        second = run_full_chaos()
        self.assertTrue(first.ok)
        self.assertTrue(second.ok)
        self.assertEqual(
            first.counts["active_locks"], second.counts["active_locks"]
        )


if __name__ == "__main__":
    unittest.main()
