"""Shared fixtures.

Integration tests run against the REAL simulator (in-process, ephemeral port,
zero HTTP mocking) and drive the REAL CLI as a subprocess — the same artifacts
the evaluator runs, exercised the same way.

The optional PostgreSQL tests spin up a real, throwaway postgres server
(initdb into a temp dir, unix socket only) and are skipped automatically when
the postgres binaries are not installed.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import uuid

import pytest

from flaky_service.server import FlakyService

# Tuning that keeps the whole suite fast without changing any semantics.
FAST_ARGS = [
    "--backoff-base", "0.05",
    "--backoff-cap", "0.2",
    "--connect-timeout", "2",
    "--read-timeout", "0.5",
    "--rps", "500",
    "--max-elapsed", "30",
    "--max-wall", "60",
]


def order(i: int = 0, **overrides) -> dict:
    """A valid trade order; tests override fields to make invalid ones."""
    payload = {
        "client_order_id": f"ord-{i}-{uuid.uuid4().hex[:8]}",
        "symbol": "AAPL",
        "side": "buy",
        "qty": 1 + i,
    }
    payload.update(overrides)
    return payload


@pytest.fixture
def service_factory():
    servers: list[FlakyService] = []

    def make(**overrides) -> tuple[FlakyService, str]:
        cfg = argparse.Namespace(
            host="127.0.0.1", port=0, seed=overrides.pop("seed", 42),
            p_500=0.0, p_429=0.0, p_timeout=0.0, p_drop=0.0, p_cut=0.0,
            p_pending=0.0, p_fail=0.0,
            retry_after=overrides.pop("retry_after", 0.3),
            hang_seconds=overrides.pop("hang_seconds", 1.5),
            disable_get=overrides.pop("disable_get", False),
            latency_ms=overrides.pop("latency_ms", 0),
            ledger=overrides.pop("ledger", None),
            signing_key=overrides.pop("signing_key", None),
            tls_cert=overrides.pop("tls_cert", None),
            tls_key=overrides.pop("tls_key", None),
        )
        for key, value in overrides.items():
            setattr(cfg, key, value)
        server = FlakyService((cfg.host, cfg.port), cfg)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        scheme = "https" if cfg.tls_cert else "http"
        return server, f"{scheme}://127.0.0.1:{server.server_address[1]}"

    yield make
    for s in servers:
        s.shutdown()
        s.server_close()


@pytest.fixture
def service(service_factory):
    """A fault-free simulator; tests force faults via scripted `_chaos` plans."""
    return service_factory()


def run_cli(
    args: list[str],
    *,
    db: str,
    base_url: str,
    env: dict | None = None,
    timeout: float = 60.0,
) -> subprocess.CompletedProcess:
    full_env = os.environ.copy()
    full_env.pop("AUTOMATION_CLI_CRASH_AFTER", None)
    full_env.pop("AUTOMATION_API_TOKEN", None)
    full_env.pop("AUTOMATION_SIGNING_KEY", None)
    full_env.update(env or {})
    return subprocess.run(
        [sys.executable, "-m", "automation_cli.cli",
         "--db", db, "--base-url", base_url, "--json", *args],
        capture_output=True, text=True, env=full_env, timeout=timeout,
    )


def write_jobs(path, payloads: list[dict]) -> str:
    text = "\n".join(json.dumps(p) for p in payloads)
    path.write_text(text + "\n")
    return str(path)


# ---- optional throwaway PostgreSQL ------------------------------------------------


def _find_pg_binaries() -> str | None:
    for name in ("initdb",):
        found = shutil.which(name)
        if found:
            return os.path.dirname(found)
    for candidate in (
        "/opt/homebrew/opt/postgresql@18/bin",
        "/opt/homebrew/opt/postgresql@16/bin",
        "/usr/lib/postgresql/16/bin",
    ):
        if os.path.exists(os.path.join(candidate, "initdb")):
            return candidate
    return None


@pytest.fixture(scope="session")
def pg_dsn(tmp_path_factory):
    bindir = _find_pg_binaries()
    if bindir is None:
        pytest.skip("postgres binaries not installed")
    datadir = tmp_path_factory.mktemp("pgdata")
    sockdir = tmp_path_factory.mktemp("pgsock")
    subprocess.run(
        [os.path.join(bindir, "initdb"), "-D", str(datadir), "-A", "trust", "-U", "postgres"],
        check=True, capture_output=True,
    )
    subprocess.run(
        [
            os.path.join(bindir, "pg_ctl"), "-D", str(datadir), "-w",
            "-o", f"-k {sockdir} -c listen_addresses=''",
            "-l", str(datadir / "log.txt"), "start",
        ],
        check=True, capture_output=True,
    )
    try:
        subprocess.run(
            [os.path.join(bindir, "createdb"), "-h", str(sockdir), "-U", "postgres",
             "automation_test"],
            check=True, capture_output=True,
        )
        yield f"postgresql://postgres@/automation_test?host={sockdir}"
    finally:
        subprocess.run(
            [os.path.join(bindir, "pg_ctl"), "-D", str(datadir), "-m", "immediate", "stop"],
            capture_output=True,
        )
