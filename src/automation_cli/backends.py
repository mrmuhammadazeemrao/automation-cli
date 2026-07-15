"""Backend selection: a filesystem path means SQLite, a DSN means PostgreSQL.

Both backends expose the same store interface and the same run-lock semantics
(shared for submitters, exclusive for resume, auto-released on process death).
"""

from __future__ import annotations

from .runlock import RunLock
from .store import Store

_PG_PREFIXES = ("postgres://", "postgresql://")


def is_postgres(target: str) -> bool:
    return target.startswith(_PG_PREFIXES)


def open_store(target: str):
    if is_postgres(target):
        from . import pg_store

        return pg_store.PgStore(target)
    return Store(target)


def make_run_lock(target: str, *, exclusive: bool):
    if is_postgres(target):
        from . import pg_store

        return pg_store.PgRunLock(target, exclusive=exclusive)
    return RunLock(target, exclusive=exclusive)
