import unittest

from ofd_lock_reclaim import CapacityExceeded, PathNamespace
from ofd_lock_reclaim.coordinator import LockCoordinator, LockMode
from ofd_lock_reclaim.errors import StaleGenerationError


class IdentityGenerationTests(unittest.TestCase):
    def test_unlink_and_path_reuse_allocates_new_identity_even_with_reused_inode(self):
        namespace = PathNamespace()
        old = namespace.create("data/ofd.dat")
        namespace.unlink("data/ofd.dat")
        new = namespace.create("data/ofd.dat", reuse_inode=True)

        self.assertNotEqual(old.file_id, new.file_id)
        self.assertEqual(old.inode_token, new.inode_token)
        self.assertEqual(old.path_generation, 1)
        self.assertEqual(new.path_generation, 2)
        self.assertIs(namespace.resolve("data/ofd.dat"), new)
        self.assertIsNone(namespace.resolve("data/old.dat"))

    def test_rename_moves_path_binding_without_changing_identity(self):
        namespace = PathNamespace()
        identity = namespace.create("incoming/file.dat")
        moved = namespace.rename("incoming/file.dat", "active/file.dat")

        self.assertIs(moved, identity)
        self.assertIsNone(namespace.resolve("incoming/file.dat"))
        self.assertIs(namespace.resolve("active/file.dat"), identity)

    def test_file_identity_capacity_is_enforced(self):
        namespace = PathNamespace(max_active_files=2, max_tombstones=2)
        namespace.create("a")
        namespace.create("b")
        with self.assertRaises(CapacityExceeded):
            namespace.create("c")

        namespace.unlink("a")
        namespace.create("c")
        with self.assertRaises(CapacityExceeded):
            namespace.create("d")

    def test_stale_generation_token_cannot_unlock_reused_path(self):
        coord = LockCoordinator()
        path = "locks/reuse.dat"
        old_identity = coord.create_file(path)
        old_handle = coord.open_file(identity=old_identity, worker_id="old")
        old_token = coord.acquire(
            request_id="old-lock",
            handle_id=old_handle.handle_id,
            region=(0, 1024),
            mode=LockMode.EXCLUSIVE,
        )
        coord.unlink_path(path)
        new_identity = coord.create_file(path, reuse_inode=True)
        new_handle = coord.open_file(path, worker_id="new")
        new_token = coord.acquire(
            request_id="new-lock",
            handle_id=new_handle.handle_id,
            region=(0, 1024),
            mode=LockMode.EXCLUSIVE,
        )

        forged = type(old_token)(
            file_id=new_identity.file_id,
            file_generation=new_identity.path_generation,
            inode_token=new_identity.inode_token,
            instance_id=old_handle.instance_id,
            lock_id=old_token.lock_id,
            epoch=old_token.epoch,
            mode=old_token.mode,
            range=old_token.range,
        )
        with self.assertRaises(StaleGenerationError):
            coord.unlock(forged)
        self.assertIsNotNone(coord._locks_by_id.get(new_token.lock_id))

        coord.unlock(old_token)
        self.assertIsNotNone(coord._locks_by_id.get(new_token.lock_id))
        coord.unlock(new_token)


if __name__ == "__main__":
    unittest.main()
