import threading
import unittest

from ofd_lock_reclaim.coordinator import LockCoordinator, LockMode
from ofd_lock_reclaim.slo import run_slo_benchmark
from ofd_lock_reclaim.validator import check_coordinator


class ConcurrencyTests(unittest.TestCase):
    def test_many_threads_same_range_all_complete_without_duplicate_owner(self):
        coord = LockCoordinator()
        coord.create_file("concurrent.dat")
        handles = [
            coord.open_file("concurrent.dat", worker_id=f"worker-{index}")
            for index in range(16)
        ]
        errors: list[BaseException] = []
        error_lock = threading.Lock()

        def worker(worker_index: int) -> None:
            try:
                for iteration in range(12):
                    token = coord.acquire(
                        request_id=f"concurrent-{worker_index}-{iteration}",
                        handle_id=handles[worker_index].handle_id,
                        region=(0, 4096),
                        mode=LockMode.EXCLUSIVE,
                        timeout=5.0,
                    )
                    coord.unlock(token)
            except BaseException as error:  # noqa: BLE001
                with error_lock:
                    errors.append(error)

        threads = [threading.Thread(target=worker, args=(index,)) for index in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10.0)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(coord.active_lock_count(), 0)
        self.assertEqual(coord.active_waiter_count(), 0)
        report = check_coordinator(coord)
        self.assertTrue(report.ok, report.issues)

    def test_slo_benchmark_reports_required_metrics(self):
        report = run_slo_benchmark(total_pairs=1600, threads=2)
        self.assertIn("ratios", report)
        self.assertGreater(report["baseline"]["completed_pairs"], 0)
        self.assertGreater(report["protected_rolling_restart"]["completed_pairs"], 0)
        self.assertLessEqual(
            report["protected_rolling_restart"]["recovery_max_ms"] / 1000.0,
            3.0,
        )
        # The default CLI uses a larger workload and enforces the exact SLO.
        # Here we only require the measured ratios to be numerically sane.
        self.assertGreater(report["ratios"]["throughput_protected_over_baseline"], 0.2)
        self.assertGreater(report["ratios"]["p99_protected_over_baseline"], 0.0)


if __name__ == "__main__":
    unittest.main()
