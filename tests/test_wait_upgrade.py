import threading
import unittest

from ofd_lock_reclaim.coordinator import LockCoordinator, LockMode, WaiterState
from ofd_lock_reclaim.errors import WaiterTimeout
from ofd_lock_reclaim.validator import check_coordinator


class WaitQueueAndUpgradeTests(unittest.TestCase):
    def test_conflicting_waiter_gets_one_grant_after_release(self):
        coord = LockCoordinator()
        coord.create_file("queue.dat")
        holder = coord.open_file("queue.dat", worker_id="holder")
        waiter_handle = coord.open_file("queue.dat", worker_id="waiter")
        holder_token = coord.acquire(
            request_id="holder", handle_id=holder.handle_id, region=(0, 1024)
        )
        waiter = coord.submit_lock(
            request_id="waiting",
            handle_id=waiter_handle.handle_id,
            region=(0, 1024),
        )
        self.assertIs(waiter.state, WaiterState.WAITING)

        coord.unlock(holder_token)
        self.assertIs(waiter.state, WaiterState.GRANTED)
        self.assertEqual(waiter.wake_count, 1)
        self.assertIsNotNone(waiter.token)
        coord.unlock(waiter.token)
        self.assertTrue(check_coordinator(coord).ok)

    def test_shared_locks_compatible_but_exclusive_conflicts(self):
        coord = LockCoordinator()
        coord.create_file("modes.dat")
        first = coord.open_file("modes.dat", worker_id="s1")
        second = coord.open_file("modes.dat", worker_id="s2")
        exclusive = coord.open_file("modes.dat", worker_id="x")
        first_token = coord.acquire(
            request_id="shared-1", handle_id=first.handle_id,
            region=(0, 1024), mode=LockMode.SHARED,
        )
        second_token = coord.acquire(
            request_id="shared-2", handle_id=second.handle_id,
            region=(512, 1536), mode=LockMode.SHARED,
        )
        waiter = coord.submit_lock(
            request_id="exclusive-wait", handle_id=exclusive.handle_id,
            region=(1536, 2048), mode=LockMode.EXCLUSIVE,
        )
        self.assertIs(waiter.state, WaiterState.GRANTED)
        coord.unlock(waiter.token)

        overlapping = coord.submit_lock(
            request_id="exclusive-overlap", handle_id=exclusive.handle_id,
            region=(768, 1280), mode=LockMode.EXCLUSIVE,
        )
        self.assertIs(overlapping.state, WaiterState.WAITING)
        coord.unlock(first_token)
        coord.unlock(second_token)
        self.assertIs(overlapping.state, WaiterState.GRANTED)
        coord.unlock(overlapping.token)

    def test_worker_exit_during_upgrade_cannot_wake_later_request(self):
        coord = LockCoordinator()
        path = "upgrade-wake.dat"
        coord.create_file(path)
        holder = coord.open_file(path, worker_id="holder")
        upgrader = coord.open_file(path, worker_id="upgrade-worker")
        late = coord.open_file(path, worker_id="late-worker")

        holder_token = coord.acquire(
            request_id="holder-x", handle_id=holder.handle_id,
            region=(2048, 4096), mode=LockMode.EXCLUSIVE,
        )
        base_token = coord.acquire(
            request_id="upgrade-base-s", handle_id=upgrader.handle_id,
            region=(0, 1024), mode=LockMode.SHARED,
        )
        upgrade = coord.submit_lock(
            request_id="upgrade", handle_id=upgrader.handle_id,
            region=(0, 4096), mode=LockMode.EXCLUSIVE,
            upgrade_token=base_token,
        )
        later = coord.submit_lock(
            request_id="later", handle_id=late.handle_id,
            region=(0, 4096), mode=LockMode.EXCLUSIVE,
        )
        self.assertIs(upgrade.state, WaiterState.WAITING)
        self.assertIs(later.state, WaiterState.WAITING)

        report = coord.worker_exit("upgrade-worker")
        self.assertIn("upgrade", report.cancelled_requests)
        self.assertIs(upgrade.state, WaiterState.CANCELLED)
        self.assertEqual(upgrade.wake_count, 1)
        self.assertIs(later.state, WaiterState.WAITING)
        self.assertEqual(later.wake_count, 0)
        self.assertIsNone(coord._locks_by_id.get(base_token.lock_id))
        self.assertIsNone(
            next((lock for lock in coord._locks_by_id.values()
                  if lock.request_id == "upgrade"), None)
        )

        coord.unlock(holder_token)
        self.assertIs(later.state, WaiterState.GRANTED)
        self.assertEqual(later.wake_count, 1)
        coord.unlock(later.token)
        self.assertTrue(check_coordinator(coord).ok)

    def test_successful_upgrade_is_atomic_and_old_token_becomes_stale(self):
        coord = LockCoordinator()
        path = "upgrade-success.dat"
        coord.create_file(path)
        holder = coord.open_file(path, worker_id="holder")
        upgrader = coord.open_file(path, worker_id="upgrader")
        holder_token = coord.acquire(
            request_id="holder", handle_id=holder.handle_id,
            region=(2048, 4096), mode=LockMode.EXCLUSIVE,
        )
        base = coord.acquire(
            request_id="base", handle_id=upgrader.handle_id,
            region=(0, 1024), mode=LockMode.SHARED,
        )
        upgrade = coord.submit_lock(
            request_id="upgrade", handle_id=upgrader.handle_id,
            region=(0, 4096), mode=LockMode.EXCLUSIVE, upgrade_token=base,
        )
        self.assertIs(upgrade.state, WaiterState.WAITING)
        coord.unlock(holder_token)
        self.assertIs(upgrade.state, WaiterState.GRANTED)
        new_token = upgrade.token
        self.assertIsNotNone(new_token)
        self.assertEqual(new_token.epoch, base.epoch + 1)
        self.assertEqual(coord.active_lock_count(), 1)

        from ofd_lock_reclaim.errors import StaleGenerationError
        with self.assertRaises(StaleGenerationError):
            coord.unlock(base)
        coord.unlock(new_token)
        self.assertEqual(coord.active_lock_count(), 0)

    def test_waiter_timeout_cancels_without_half_lock(self):
        coord = LockCoordinator()
        coord.create_file("timeout.dat")
        holder = coord.open_file("timeout.dat", worker_id="holder")
        waiter_handle = coord.open_file("timeout.dat", worker_id="waiter")
        holder_token = coord.acquire(
            request_id="holder", handle_id=holder.handle_id, region=(0, 64)
        )
        waiter = coord.submit_lock(
            request_id="timeout-wait", handle_id=waiter_handle.handle_id, region=(0, 64)
        )
        with self.assertRaises(WaiterTimeout):
            coord.await_waiter(waiter, timeout=0.01)
        self.assertIs(waiter.state, WaiterState.TIMEOUT)
        self.assertEqual(waiter.wake_count, 1)
        self.assertIsNotNone(coord._locks_by_id.get(holder_token.lock_id))
        coord.unlock(holder_token)

    def test_blocking_acquire_thread_is_awakened_once(self):
        coord = LockCoordinator()
        coord.create_file("blocking.dat")
        holder = coord.open_file("blocking.dat", worker_id="holder")
        waiter_handle = coord.open_file("blocking.dat", worker_id="blocked")
        holder_token = coord.acquire(
            request_id="holder", handle_id=holder.handle_id, region=(0, 256)
        )
        result: dict[str, object] = {}

        def blocked_call() -> None:
            try:
                result["token"] = coord.acquire(
                    request_id="blocking-request",
                    handle_id=waiter_handle.handle_id,
                    region=(0, 256),
                    timeout=5.0,
                )
            except BaseException as error:  # noqa: BLE001
                result["error"] = error

        thread = threading.Thread(target=blocked_call)
        thread.start()
        deadline = threading.Event()
        for _ in range(100):
            if coord.active_waiter_count() == 1:
                break
            deadline.wait(0.01)
        self.assertEqual(coord.active_waiter_count(), 1)
        coord.unlock(holder_token)
        thread.join(timeout=2.0)
        self.assertFalse(thread.is_alive())
        self.assertNotIn("error", result)
        token = result["token"]
        coord.unlock(token)
        self.assertTrue(check_coordinator(coord).ok)


if __name__ == "__main__":
    unittest.main()
