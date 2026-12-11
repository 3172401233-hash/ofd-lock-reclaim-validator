import errno
import fcntl
import os
import struct
import sys
import tempfile
import unittest


@unittest.skipUnless(
    sys.platform.startswith("linux") and hasattr(fcntl, "F_OFD_SETLK"),
    "Linux F_OFD_SETLK is required for the kernel OFD probe",
)
class OsOFDKernelSemanticsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.temp_dir.name, "ofd-kernel.dat")
        with open(self.path, "wb") as handle:
            handle.truncate(8192)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    @staticmethod
    def flock_record(lock_type: int, start: int = 0, length: int = 4096) -> bytes:
        return struct.pack(
            "hhqql",
            lock_type,
            0,  # SEEK_SET
            start,
            length,
            0,  # pid is ignored by F_OFD_SETLK
        )

    def test_duplicated_descriptor_shares_ofd_and_one_close_keeps_lock(self):
        owner_fd = os.open(self.path, os.O_RDWR)
        duplicate_fd = os.dup(owner_fd)
        other_fd: int | None = None
        try:
            write_lock = self.flock_record(fcntl.F_WRLCK)
            fcntl.fcntl(owner_fd, fcntl.F_OFD_SETLK, write_lock)
            # A duplicate refers to the same open file description.
            fcntl.fcntl(duplicate_fd, fcntl.F_OFD_SETLK, write_lock)

            os.close(duplicate_fd)
            duplicate_fd = -1

            other_fd = os.open(self.path, os.O_RDWR)
            with self.assertRaises(OSError) as context:
                fcntl.fcntl(other_fd, fcntl.F_OFD_SETLK, write_lock)
            self.assertIn(context.exception.errno, (errno.EAGAIN, errno.EACCES))

            fcntl.fcntl(
                owner_fd,
                fcntl.F_OFD_SETLK,
                self.flock_record(fcntl.F_UNLCK),
            )
            fcntl.fcntl(other_fd, fcntl.F_OFD_SETLK, write_lock)
        finally:
            if duplicate_fd >= 0:
                os.close(duplicate_fd)
            if other_fd is not None:
                os.close(other_fd)
            os.close(owner_fd)


if __name__ == "__main__":
    unittest.main()
