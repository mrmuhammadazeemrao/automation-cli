"""Persistence and transport hygiene: only sanitized response fields are
stored, plain http to non-loopback hosts is refused, and HMAC signing plus
HTTPS verification work end to end."""

import json
import subprocess

import pytest

from automation_cli.store import Store
from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def test_persisted_responses_contain_only_whitelisted_fields(tmp_path, service):
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    assert run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url).returncode == 0
    store = Store(db)
    (job,) = store.all_jobs()
    stored = [json.loads(t["response_json"]) for t in store.attempts_for(job.job_id)
              if t["response_json"]]
    assert stored, "the success attempt should persist a sanitized response"
    for body in stored:
        assert set(body) <= {"idempotency_key", "service_job_id", "status"}


def test_plain_http_to_non_loopback_is_refused(tmp_path):
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS],
                   db=db, base_url="http://internal.example.com:8080")
    assert proc.returncode == 2  # config error, before any DB write or network byte
    assert "http" in proc.stderr


def test_hmac_signed_requests_are_verified_by_the_server(tmp_path, service_factory):
    _, base_url = service_factory(signing_key="shared-secret-1")
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])

    good = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url,
                   env={"AUTOMATION_SIGNING_KEY": "shared-secret-1"})
    assert good.returncode == 0, good.stderr

    jobs2 = write_jobs(tmp_path / "jobs2.jsonl", [order(2)])
    bad = run_cli(["submit", "--file", jobs2, *FAST_ARGS], db=db, base_url=base_url,
                  env={"AUTOMATION_SIGNING_KEY": "wrong-secret"})
    assert bad.returncode == 3  # 401 is a permanent rejection, loudly reported
    (job,) = [j for j in json.loads(bad.stdout)["jobs"]
              if j["state"] == "FAILED_PERMANENT"]
    assert "http_401" in job["last_error"]


def test_https_with_private_ca_and_verification(tmp_path, service_factory):
    openssl_cnf = tmp_path / "openssl.cnf"
    openssl_cnf.write_text(
        "[req]\ndistinguished_name=dn\nx509_extensions=ext\nprompt=no\n"
        "[dn]\nCN=127.0.0.1\n[ext]\nsubjectAltName=IP:127.0.0.1\n"
    )
    cert, key = str(tmp_path / "cert.pem"), str(tmp_path / "key.pem")
    made = subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
         "-keyout", key, "-out", cert, "-config", str(openssl_cnf)],
        capture_output=True,
    )
    if made.returncode != 0:
        pytest.skip(f"openssl unavailable/failed: {made.stderr.decode()[:100]}")

    _, base_url = service_factory(tls_cert=cert, tls_key=key)
    assert base_url.startswith("https://")
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    proc = run_cli(["--ca-bundle", cert, "submit", "--file", jobs, *FAST_ARGS],
                   db=db, base_url=base_url)
    assert proc.returncode == 0, proc.stderr
