"""Persisting idempotency state and hardening reconciliation: a 404 from a
server whose identity changed must not authorize resubmission, and a persistent
ledger reconciles cleanly across a restart."""

import json

from automation_cli.store import Store
from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def test_404_after_server_restart_is_distrusted(tmp_path, service_factory):
    server1, base_url = service_factory()
    port = server1.server_address[1]
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])

    # The server processes the job; the client dies before recording it.
    crashed = run_cli(
        ["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url,
        env={"AUTOMATION_CLI_CRASH_AFTER": "after-send-before-record"},
    )
    assert crashed.returncode == 137
    assert sum(e["process_count"] for e in server1.ledger.values()) == 1

    # The memory-only server restarts: fresh ledger, fresh instance id.
    server1.shutdown()
    server1.server_close()
    server2, _ = service_factory(port=port)

    # resume sees a 404 for the key, but the instance changed: resubmitting
    # here is exactly how the same order executes twice. It must refuse.
    resume = run_cli(["resume", *FAST_ARGS], db=db, base_url=base_url)
    assert resume.returncode == 4
    summary = json.loads(resume.stdout)["summary"]
    assert summary["reconcile_untrusted_404"] == 1
    assert len(server2.ledger) == 0  # nothing was resent

    # With the explicit operator override, resubmission is authorized.
    accepted = run_cli(["resume", "--accept-404", *FAST_ARGS], db=db, base_url=base_url)
    assert accepted.returncode == 0
    assert sum(e["process_count"] for e in server2.ledger.values()) == 1


def test_mid_run_restart_between_healthz_and_get_is_caught(tmp_path, service_factory):
    """Trust is re-verified AT 404 time, not snapshotted at preflight. If the
    server restarts after the health check but before a reconcile GET, the 404
    must still be distrusted."""
    server1, base_url = service_factory()
    port = server1.server_address[1]
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    crashed = run_cli(
        ["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url,
        env={"AUTOMATION_CLI_CRASH_AFTER": "after-send-before-record"},
    )
    assert crashed.returncode == 137
    # Record the (matching) instance id so preflight would pass; then restart
    # the server so the reconcile GET hits a fresh instance.
    Store(db).set_meta("server_instance", server1.epoch)
    server1.shutdown()
    server1.server_close()
    server2, _ = service_factory(port=port)
    assert server2.epoch != server1.epoch

    resume = run_cli(["resume", *FAST_ARGS], db=db, base_url=base_url)
    assert resume.returncode == 4  # the 404 is distrusted even though preflight "passed"
    assert len(server2.ledger) == 0


def test_persistent_ledger_survives_restart_and_reconciles_cleanly(tmp_path, service_factory):
    ledger_file = str(tmp_path / "ledger.json")
    server1, base_url = service_factory(ledger=ledger_file)
    port = server1.server_address[1]
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])

    crashed = run_cli(
        ["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url,
        env={"AUTOMATION_CLI_CRASH_AFTER": "after-send-before-record"},
    )
    assert crashed.returncode == 137

    server1.shutdown()
    server1.server_close()
    server2, _ = service_factory(port=port, ledger=ledger_file)  # same identity, same ledger

    resume = run_cli(["resume", *FAST_ARGS], db=db, base_url=base_url)
    assert resume.returncode == 0, resume.stderr
    summary = json.loads(resume.stdout)["summary"]
    assert summary["reconciled_found"] == 1  # found across the restart; no resend
    assert sum(e["process_count"] for e in server2.ledger.values()) == 1
