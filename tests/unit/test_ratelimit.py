import threading
import time

from automation_cli.ratelimit import PauseGate, TokenBucket, sliced_wait


def test_sliced_wait_completes_when_no_shutdown():
    ev = threading.Event()
    start = time.monotonic()
    assert sliced_wait(0.15, ev) is False
    assert time.monotonic() - start >= 0.14


def test_sliced_wait_returns_promptly_on_shutdown():
    ev = threading.Event()
    threading.Timer(0.05, ev.set).start()
    start = time.monotonic()
    assert sliced_wait(5.0, ev) is True
    assert time.monotonic() - start < 1.0


def test_token_bucket_enforces_rate():
    ev = threading.Event()
    bucket = TokenBucket(rate=20.0, capacity=1.0)
    start = time.monotonic()
    for _ in range(5):
        assert bucket.acquire(ev)
    # 4 refills at 20/s after the initial token: >= ~0.2s
    assert time.monotonic() - start >= 0.15


def test_token_bucket_aborts_on_shutdown():
    ev = threading.Event()
    bucket = TokenBucket(rate=0.01, capacity=1.0)
    assert bucket.acquire(ev)          # drains the only token
    threading.Timer(0.05, ev.set).start()
    assert bucket.acquire(ev) is False  # would take 100s; shutdown interrupts


def test_pause_gate_blocks_then_opens():
    ev = threading.Event()
    gate = PauseGate()
    gate.pause_for(0.15)
    start = time.monotonic()
    assert gate.wait_until_open(ev)
    assert time.monotonic() - start >= 0.14


def test_pause_gate_deadline_extends_never_shortens():
    gate = PauseGate()
    gate.pause_for(0.5)
    gate.pause_for(0.1)  # a second, milder 429 must not open the gate early
    assert gate.seconds_remaining() > 0.3


def test_pause_gate_aborts_on_shutdown():
    ev = threading.Event()
    gate = PauseGate()
    gate.pause_for(10.0)
    threading.Timer(0.05, ev.set).start()
    assert gate.wait_until_open(ev) is False
