"""Cross-process run coordination via OS advisory file locks.

Why this exists: `resume` sweeps IN_FLIGHT rows on the assumption that their
owner is dead. A timestamp heuristic cannot prove that — a live worker might
just be slow. An flock CAN: the OS releases it when the process dies (kill -9
included), so *a held lock is proof of liveness* and a free lock is proof the
previous run is gone.

Lock modes:
  - submit / reconcile hold the lock SHARED: any number may run concurrently
    against one DB — the CAS claim makes that safe (and tested).
  - resume takes it EXCLUSIVE: sweeping is only correct when no other run is
    alive to own the rows it sweeps, and no run may start mid-sweep.
"""

from __future__ import annotations

import fcntl
import os
from pathlib import Path


class RunLockHeld(Exception):
    def __init__(self, path: str, exclusive: bool):
        mode = "exclusive" if exclusive else "shared"
        super().__init__(
            f"another run is active against this state DB (could not take {mode} lock on {path}). "
            "Wait for it to finish — or if it crashed, the OS has already released its lock, "
            "so this message means a run is genuinely alive."
        )


class RunLock:
    def __init__(self, db_path: str | Path, *, exclusive: bool):
        # Canonicalize: a symlink alias of the DB path must map to the SAME
        # lock file, or two runs could hold "the" lock simultaneously.
        real = Path(db_path).expanduser().resolve()
        self.path = str(real) + ".lock"
        self.exclusive = exclusive
        self._fh = None

    def __enter__(self) -> RunLock:
        # The lock is taken before the store opens, so on a first run the
        # state directory may not exist yet; create it here or the very first
        # `submit` on a fresh machine dies on the lock file.
        parent = Path(self.path).parent
        if not parent.exists():
            parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(self.path, os.O_CREAT | os.O_WRONLY, 0o600)
        self._fh = os.fdopen(fd, "a")
        flags = (fcntl.LOCK_EX if self.exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB
        try:
            fcntl.flock(self._fh, flags)
        except OSError:
            self._fh.close()
            self._fh = None
            raise RunLockHeld(self.path, self.exclusive) from None
        return self

    def __exit__(self, *exc) -> None:
        if self._fh is not None:
            fcntl.flock(self._fh, fcntl.LOCK_UN)
            self._fh.close()
            self._fh = None
