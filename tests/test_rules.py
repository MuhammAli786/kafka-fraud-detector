from decimal import Decimal

import pytest

from fraud_detector.generator import transactions
from fraud_detector.rules import AccountState, InvalidTransaction, evaluate, validate

MINUTE = 60_000
HOUR = 60 * MINUTE


def txn(n, when, amount="10.00", kind="PURCHASE"):
    return {"transaction_id": f"t{n}", "account_id": "ACC-1", "type": kind,
            "amount": Decimal(amount), "currency": "CAD", "event_time_ms": when}


def run(txns, state=None):
    state = state or AccountState()
    return [alert for t in txns for alert in evaluate(state, t)]


def test_five_payments_in_two_minutes_alert_once():
    alerts = run([txn(i, i * 1000) for i in range(8)])
    assert [a["rule"] for a in alerts] == ["VELOCITY"]
    assert alerts[0]["triggered_by"] == "t4"
    assert alerts[0]["total_amount"] == Decimal("50.00")


def test_slow_payments_do_not_alert():
    assert run([txn(i, i * MINUTE) for i in range(20)]) == []


def test_second_burst_alerts_again():
    first = [txn(i, i * 1000) for i in range(5)]
    second = [txn(10 + i, HOUR + i * 1000) for i in range(5)]
    assert len(run(first + second)) == 2


def test_deposits_just_under_the_threshold_alert():
    alerts = run([txn(i, i * HOUR, "9500.00", "CASH_DEPOSIT") for i in range(3)])
    assert [a["rule"] for a in alerts] == ["STRUCTURING"]
    assert alerts[0]["total_amount"] == Decimal("28500.00")


@pytest.mark.parametrize("amount,kind,gap", [
    ("10000.00", "CASH_DEPOSIT", HOUR),  # at the threshold, so it is reported anyway
    ("7999.99", "CASH_DEPOSIT", HOUR),
    ("9500.00", "PURCHASE", HOUR),
    ("9500.00", "CASH_DEPOSIT", 13 * HOUR),  # never 3 within 24 hours
])
def test_structuring_near_misses(amount, kind, gap):
    assert run([txn(i, i * gap, amount, kind) for i in range(6)]) == []


def test_repeated_transaction_counts_once():
    assert run([txn(1, i * 1000) for i in range(10)]) == []


def test_state_survives_a_restart():
    state = AccountState()
    run([txn(i, i * 1000) for i in range(4)], state)
    restored = AccountState.from_json(state.to_json())
    assert len(run([txn(4, 4000)], restored)) == 1


@pytest.mark.parametrize("amount", ["0.00", "-1.00"])
def test_invalid_amount_is_rejected(amount):
    with pytest.raises(InvalidTransaction):
        validate(txn(1, 0, amount))


def test_generator_is_repeatable_and_ordered():
    first = list(transactions(5_000, seed=3, start_ms=0))
    assert first == list(transactions(5_000, seed=3, start_ms=0))
    assert len({t["transaction_id"] for t in first}) == 5_000
