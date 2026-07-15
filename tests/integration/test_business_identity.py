"""Business identity: a caller-supplied client_order_id is the idempotency
boundary. Same id + different payload is refused; two identical payloads with
distinct ids both execute."""

import json

from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def test_conflicting_resubmission_of_same_order_id_is_refused(tmp_path, service):
    server, base_url = service
    db = str(tmp_path / "s.db")
    payload = order(7)
    first = run_cli(
        ["submit", "--file", write_jobs(tmp_path / "a.jsonl", [payload]), *FAST_ARGS],
        db=db, base_url=base_url,
    )
    assert first.returncode == 0
    changed = {**payload, "qty": payload["qty"] + 99}
    second = run_cli(
        ["submit", "--file", write_jobs(tmp_path / "b.jsonl", [changed]), *FAST_ARGS],
        db=db, base_url=base_url,
    )
    assert second.returncode == 3
    (line,) = json.loads(second.stdout)["rejected_lines"]
    assert "DIFFERENT payload" in line["error"]
    assert sum(e["process_count"] for e in server.ledger.values()) == 1  # nothing re-executed


def test_two_identical_orders_with_distinct_ids_both_execute(tmp_path, service):
    server, base_url = service
    db = str(tmp_path / "s.db")
    base = order(0)
    twin_a = {**base, "client_order_id": "twin-A"}
    twin_b = {**base, "client_order_id": "twin-B"}
    proc = run_cli(
        ["submit", "--file", write_jobs(tmp_path / "t.jsonl", [twin_a, twin_b]), *FAST_ARGS],
        db=db, base_url=base_url,
    )
    assert proc.returncode == 0
    assert len(server.ledger) == 2  # intentionally identical orders are two orders
