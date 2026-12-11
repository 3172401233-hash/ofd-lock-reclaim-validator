import unittest

from ofd_lock_reclaim.coordinator import LockCoordinator, LockMode
from ofd_lock_reclaim.errors import DescriptorClosed
from ofd_lock_reclaim.validator import check_coordinator


class DescriptorReferenceTests(unittest.TestCase):
    def test_one_duplicate_close_does_not_release_shared_instance_lock(self):
        coord = LockCoordinator()
        path = "service/ofd.dat"
        coord.create_file(path)
        parent = coord.open_file(path, worker_id="parent")
        old_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="worker-old")
        new_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="worker-new")
        token = coord.acquire(
            request_id="shared-instance-lock",
            handle_id=new_worker.handle_id,
            region=(0, 4096),
            mode=LockMode.EXCLUSIVE,
        )

        result = coord.close_descriptor(old_worker.handle_id)
        self.assertEqual(result.remaining_refs, 2)
        self.assertFalse(result.reclaimed_instance)
        self.assertEqual(result.released_lock_ids, ())
        self.assertIsNotNone(coord._locks_by_id.get(token.lock_id))
        self.assertEqual(coord.descriptor_ref_count(), 2)

        result = coord.close_descriptor(new_worker.handle_id)
        self.assertEqual(result.remaining_refs, 1)
        self.assertFalse(result.reclaimed_instance)
        self.assertIsNotNone(coord._locks_by_id.get(token.lock_id))

        result = coord.close_descriptor(parent.handle_id)
        self.assertTrue(result.reclaimed_instance)
        self.assertEqual(result.released_lock_ids, (token.lock_id,))
        self.assertIsNone(coord._locks_by_id.get(token.lock_id))

        release_events = [
            record
            for record in coord.completions.items()
            if record.kind == "lock-release" and record.detail.get("lock_id") == token.lock_id
        ]
        self.assertEqual(len(release_events), 1)
        with self.assertRaises(DescriptorClosed):
            coord.close_descriptor(parent.handle_id)
        self.assertTrue(check_coordinator(coord).ok)

    def test_worker_exit_closes_only_its_duplicate_and_keeps_other_refs(self):
        coord = LockCoordinator()
        path = "service/rolling.dat"
        coord.create_file(path)
        parent = coord.open_file(path, worker_id="parent")
        old_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="worker-old")
        new_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="worker-new")
        token = coord.acquire(
            request_id="rolling-lock",
            handle_id=new_worker.handle_id,
            region=(0, 8192),
        )

        report = coord.worker_exit("worker-old")
        self.assertEqual(report.closed_handles, (old_worker.handle_id,))
        self.assertEqual(report.released_lock_ids, ())
        instance = coord._instances[parent.instance_id]
        self.assertEqual(instance.refcount, 2)
        self.assertIsNotNone(coord._locks_by_id.get(token.lock_id))
        self.assertTrue(check_coordinator(coord).ok)

    def test_last_worker_exit_reclaims_lock_exactly_once(self):
        coord = LockCoordinator()
        coord.create_file("solo.dat")
        handle = coord.open_file("solo.dat", worker_id="solo-worker")
        token = coord.acquire(
            request_id="solo-lock", handle_id=handle.handle_id, region=(0, 128)
        )
        report = coord.worker_exit("solo-worker")
        self.assertEqual(report.released_lock_ids, (token.lock_id,))
        self.assertEqual(coord.active_lock_count(), 0)
        self.assertEqual(coord.descriptor_ref_count(), 0)
        self.assertTrue(check_coordinator(coord).ok)


if __name__ == "__main__":
    unittest.main()
