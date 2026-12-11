"""Path namespace and immutable file identities.

A path is only a name binding.  Locks and open descriptors refer to a
``FileIdentity``.  After ``unlink`` the identity remains alive for existing
open descriptions; creating the same path allocates a new identity even if
the logical inode number is reused.  ``rename`` changes only the path binding
and never changes the identity.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass

from .errors import CapacityExceeded


@dataclass(frozen=True)
class FileIdentity:
    """Stable identity of one file instance, not one path string."""

    file_id: int
    identity_token: str
    path_generation: int
    inode_token: int


class PathNamespace:
    def __init__(self, max_active_files: int = 4_096, max_tombstones: int = 4_096) -> None:
        self._max_active_files = max_active_files
        self._max_tombstones = max_tombstones
        self._paths: dict[str, FileIdentity] = {}
        self._active: dict[int, FileIdentity] = {}
        self._tombstones: OrderedDict[int, FileIdentity] = OrderedDict()
        self._path_generations: dict[str, int] = {}
        self._last_inode_by_path: dict[str, int] = {}
        self._next_file_id = 1
        self._next_inode = 1_000_000
        self._next_identity_token = 1

    def create(
        self,
        path: str,
        *,
        reuse_inode: bool = False,
    ) -> FileIdentity:
        if not isinstance(path, str) or not path:
            raise ValueError("path must be a non-empty string")
        if path in self._paths:
            raise FileExistsError(f"path already exists: {path}")
        if len(self._active) >= self._max_active_files:
            raise CapacityExceeded(f"max active files {self._max_active_files} reached")

        path_generation = self._path_generations.get(path, 0) + 1
        self._path_generations[path] = path_generation
        if reuse_inode and path in self._last_inode_by_path:
            inode_token = self._last_inode_by_path[path]
        else:
            inode_token = self._next_inode
            self._next_inode += 1

        identity = FileIdentity(
            file_id=self._next_file_id,
            identity_token=f"file-{self._next_identity_token:08d}",
            path_generation=path_generation,
            inode_token=inode_token,
        )
        self._next_file_id += 1
        self._next_identity_token += 1
        self._paths[path] = identity
        self._active[identity.file_id] = identity
        return identity

    def unlink(self, path: str) -> FileIdentity:
        identity = self._paths.pop(path, None)
        if identity is None:
            raise FileNotFoundError(f"path does not exist: {path}")
        self._active.pop(identity.file_id, None)
        self._last_inode_by_path[path] = identity.inode_token
        self._tombstones[identity.file_id] = identity
        while len(self._tombstones) > self._max_tombstones:
            self._tombstones.popitem(last=False)
        return identity

    def rename(self, old_path: str, new_path: str) -> FileIdentity:
        if old_path == new_path:
            identity = self.resolve(old_path)
            if identity is None:
                raise FileNotFoundError(f"path does not exist: {old_path}")
            return identity
        identity = self._paths.pop(old_path, None)
        if identity is None:
            raise FileNotFoundError(f"path does not exist: {old_path}")
        if new_path in self._paths:
            raise FileExistsError(f"destination path already exists: {new_path}")
        self._paths[new_path] = identity
        return identity

    def resolve(self, path: str) -> FileIdentity | None:
        return self._paths.get(path)

    def require(self, path: str) -> FileIdentity:
        identity = self.resolve(path)
        if identity is None:
            raise FileNotFoundError(f"path does not exist: {path}")
        return identity

    def get_identity(self, file_id: int) -> FileIdentity | None:
        return self._active.get(file_id) or self._tombstones.get(file_id)

    def current_path(self, file_id: int) -> str | None:
        for path, identity in self._paths.items():
            if identity.file_id == file_id:
                return path
        return None

    def active_file_count(self) -> int:
        return len(self._active)

    def tombstone_count(self) -> int:
        return len(self._tombstones)

    def path_count(self) -> int:
        return len(self._paths)

    def snapshot_paths(self) -> dict[str, FileIdentity]:
        return dict(self._paths)
