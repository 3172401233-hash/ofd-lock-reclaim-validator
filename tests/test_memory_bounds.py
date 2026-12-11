import unittest

from ofd_lock_reclaim.coordinator import LockCoordinator
from ofd_lock_reclaim.errors import CapacityExceeded
from ofd_lock_reclaim.limits import Limits
from ofd_lock_reclaim.validator import check_coordinator


class MemoryBoundTests(unittest.TestCase):
    def test_ring_logs_have_hard_caps(self):
        coord = LockCoordinator(Limits(max_completion_records=4, max_trace_events=4))
        for index in range(10):
            coord._completions.record("test", f"r-{index}", "ok")
            coord._events.append("test", float(index), index=index)
        self.assertEqual(len(coord.completions), 4)
        self.assertEqual(coord.trace_count(), 4)

    def test_file_capacity_is_enforced(self):
        coord = LockCoordinator(Limits(max_files=2))
        coord.create_file("cap/a")
        coord.create_file("cap/b")
        with self.assertRaises(CapacityExceeded):
            coord.create_file("cap/c")

    def test_descriptor_reference_capacity_is_enforced(self):
        coord = LockCoordinator(
            Limits(
                max_open_instances=10,
                max_descriptor_refs=4,
                max_active_locks=10,
                max_waiters=10,
            )
        )
        coord.create_file("descriptor-cap.dat")
        handle = coord.open_file("descriptor-cap.dat", worker_id="cap")
        coord.duplicate_descriptor(handle.handle_id, worker_id="dup-1")
        coord.duplicate_descriptor(handle.handle_id, worker_id="dup-2")
        coord.duplicate_descriptor(handle.handle_id, worker_id="dup-3")
        self.assertEqual(coord.descriptor_ref_count(), 4)
        with self.assertRaises(CapacityExceeded):
            coord.duplicate_descriptor(handle.handle_id, worker_id="dup-overflow")
        self.assertTrue(check_coordinator(coord).ok)

    def test_open_instance_capacity_is_enforced(self):
        coord = LockCoordinator(
            Limits(max_open_instances=2, max_descriptor_refs=10, max_files=10)
        )
        coord.create_file("instance-cap.dat")
        coord.open_file("instance-cap.dat", worker_id="one")
        coord.open_file("instance-cap.dat", worker_id="two")
        with self.assertRaises(CapacityExceeded):
            coord.open_file("instance-cap.dat", worker_id="three")

    def test_active_lock_capacity_is_enforced(self):
        coord = LockCoordinator(
            Limits(
                max_files=10,
                max_open_instances=10,
                max_descriptor_refs=10,
                max_active_locks=3,
                max_waiters=10,
            )
        )
        handles = []
        for index in range(4):
            path = f"lock-cap/{index}.dat"
            coord.create_file(path)
            handles.append(coord.open_file(path, worker_id=f"lock-{index}"))
        for index in range(3):
            coord.acquire(
                request_id=f"cap-lock-{index}",
                handle_id=handles[index].handle_id,
                region=(0, 64),
            )
        with self.assertRaises(CapacityExceeded):
            coord.acquire(
                request_id="cap-lock-overflow",
                handle_id=handles[3].handle_id,
                region=(0, 64),
            )
        self.assertEqual(coord.active_lock_count(), 3)
        self.assertTrue(check_coordinator(coord).ok)

    def test_waiter_capacity_is_enforced(self):
        coord = LockCoordinator(
            Limits(
                max_files=10,
                max_open_instances=10,
                max_descriptor_refs=10,
                max_active_locks=10,
                max_waiters=2,
            )
        )
        coord.create_file("waiter-cap.dat")
        holder = coord.open_file("waiter-cap.dat", worker_id="holder")
        coord.acquire(
            request_id="waiter-holder",
            handle_id=holder.handle_id,
            region=(0, 64),
        )
        waiter_handles = [
            coord.open_file("waiter-cap.dat", worker_id=f"waiter-{index}")
            for index in range(3)
        ]
        coord.submit_lock(
            request_id="cap-waiter-1",
            handle_id=waiter_handles[0].handle_id,
            region=(0, 64),
        )
        coord.submit_lock(
            request_id="cap-waiter-2",
            handle_id=waiter_handles[1].handle_id,
            region=(0, 64),
        )
        with self.assertRaises(CapacityExceeded):
            coord.submit_lock(
                request_id="cap-waiter-3",
                handle_id=waiter_handles[2].handle_id,
                region=(0, 64),
            )
        self.assertEqual(coord.active_waiter_count(), 2)
        self.assertTrue(check_coordinator(coord).ok)

    def test_identity_tombstones_are_bounded(self):
        coord = LockCoordinator(Limits(max_identity_tombstones=2))
        for index in range(5):
            path = f"tomb/{index}.dat"
            coord.create_file(path)
            coord.unlink_path(path)
        self.assertLessEqual(coord.namespace.tombstone_count(), 2)


if __name__ == "__main__":
    unittest.main()
