import json

import pytest

from automation_cli.cli import _reject_constant, validate_order


def _ok(**overrides):
    order = {"client_order_id": "ord-1", "symbol": "AAPL", "side": "buy", "qty": 10}
    order.update(overrides)
    return order


def test_valid_market_order():
    assert validate_order(_ok()) is None


def test_valid_limit_order():
    assert validate_order(_ok(type="limit", limit_price=189.5)) is None


@pytest.mark.parametrize(
    ("mutation", "fragment"),
    [
        ({"client_order_id": None}, "client_order_id"),
        ({"client_order_id": ""}, "client_order_id"),
        ({"client_order_id": "x" * 200}, "client_order_id"),
        ({"symbol": ""}, "symbol"),
        ({"side": "hold"}, "side"),
        ({"qty": 0}, "qty"),
        ({"qty": -1}, "qty"),
        ({"qty": "10"}, "qty"),
        ({"qty": True}, "qty"),
        ({"type": "stop"}, "type"),
        ({"type": "limit"}, "limit_price"),                       # limit without a price
        ({"type": "limit", "limit_price": 0}, "limit_price"),
        ({"type": "limit", "limit_price": "189"}, "limit_price"),
        ({"limit_price": 10.0}, "limit_price"),                   # price on a market order
    ],
)
def test_invalid_orders_are_rejected_with_a_reason(mutation, fragment):
    problem = validate_order(_ok(**mutation))
    assert problem is not None and fragment in problem


def test_nan_and_infinity_are_rejected_at_parse_time():
    """json.loads accepts NaN/Infinity by default; the ingestion path must not."""
    for raw in ('{"qty": NaN}', '{"qty": Infinity}', '{"qty": -Infinity}'):
        with pytest.raises(ValueError):
            json.loads(raw, parse_constant=_reject_constant)


def test_float_nan_smuggled_as_number_is_rejected_by_the_gate():
    assert validate_order(_ok(qty=float("nan"))) is not None
    assert validate_order(_ok(qty=float("inf"))) is not None
