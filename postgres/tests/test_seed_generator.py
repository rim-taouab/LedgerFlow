"""Unit tests for the generator's pure domain logic (no database)."""

import random
from decimal import Decimal

import pytest
import seed_generator as sg


def test_money_quantizes_to_cents():
    assert sg.money(10) == Decimal("10.00")
    assert sg.money("3.1") == Decimal("3.10")
    assert sg.money(2.005) == Decimal("2.01")  # ROUND_HALF_UP


def test_order_total_sums_quantity_times_price():
    items = [(2, Decimal("9.99")), (1, Decimal("4.00")), (3, Decimal("1.50"))]
    # 19.98 + 4.00 + 4.50 = 28.48
    assert sg.order_total(items) == Decimal("28.48")


def test_order_total_empty_is_zero():
    assert sg.order_total([]) == Decimal("0.00")


@pytest.mark.parametrize(
    ("current", "nxt", "expected"),
    [
        ("pending", "confirmed", True),
        ("pending", "cancelled", True),
        ("pending", "delivered", False),
        ("confirmed", "shipped", True),
        ("shipped", "delivered", True),
        ("delivered", "shipped", False),
        ("cancelled", "pending", False),
    ],
)
def test_is_valid_transition(current, nxt, expected):
    assert sg.is_valid_transition(current, nxt) is expected


def test_next_order_status_is_always_valid_or_none():
    rng = random.Random(0)
    for status in sg.ORDER_STATUS_TRANSITIONS:
        for _ in range(50):
            nxt = sg.next_order_status(status, rng)
            if nxt is None:
                assert sg.ORDER_STATUS_TRANSITIONS[status] == []
            else:
                assert sg.is_valid_transition(status, nxt)


def test_terminal_statuses_return_none():
    rng = random.Random(0)
    assert sg.next_order_status("delivered", rng) is None
    assert sg.next_order_status("cancelled", rng) is None


def test_transition_targets_are_known_statuses():
    known = set(sg.ORDER_STATUS_TRANSITIONS)
    for targets in sg.ORDER_STATUS_TRANSITIONS.values():
        assert set(targets) <= known


def test_events_flag_overrides_duration():
    assert sg.parse_args([]).events is None
    assert sg.parse_args(["--events", "500"]).events == 500


def test_action_weights_cover_all_handlers():
    # Every weighted action name must map to a real Workload method.
    for name, weight in sg.Workload.ACTIONS:
        assert weight > 0
        assert callable(getattr(sg.Workload, name))
