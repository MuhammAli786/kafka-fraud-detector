"""The fraud rules. Pure Python with no Kafka, so they are easy to test.

Windows use the time inside the transaction (event time), not the time it was processed.
That way a restart or a slow consumer gives the same alerts.
"""

import json
import uuid
from dataclasses import dataclass, field
from decimal import Decimal

VELOCITY_COUNT = 5
VELOCITY_WINDOW_MS = 2 * 60 * 1000

# Structuring: splitting cash into deposits just under the $10,000 reporting threshold.
REPORTING_THRESHOLD = Decimal("10000")
STRUCTURING_FLOOR = Decimal("8000")
STRUCTURING_COUNT = 3
STRUCTURING_WINDOW_MS = 24 * 60 * 60 * 1000


class InvalidTransaction(ValueError):
    """The record decoded correctly but its contents make no sense."""


@dataclass
class AccountState:
    """What the rules remember about one account. Entries are [transaction_id, event_time_ms, amount]."""

    recent: list = field(default_factory=list)
    deposits: list = field(default_factory=list)
    firing: list = field(default_factory=list)  # rules already alerted for the current burst

    def to_json(self) -> bytes:
        return json.dumps(
            {"recent": self.recent, "deposits": self.deposits, "firing": self.firing}
        ).encode()

    @classmethod
    def from_json(cls, data: bytes) -> "AccountState":
        return cls(**json.loads(data))


def validate(txn: dict) -> None:
    if not txn["account_id"]:
        raise InvalidTransaction("account_id is empty")
    if txn["amount"] <= 0:
        raise InvalidTransaction(f"amount must be positive, got {txn['amount']}")


def evaluate(state: AccountState, txn: dict) -> list[dict]:
    """Update the account's state with one transaction and return any new alerts."""
    entry = [txn["transaction_id"], txn["event_time_ms"], str(txn["amount"])]
    if any(seen[0] == entry[0] for seen in state.recent + state.deposits):
        return []  # already counted, for example a dead letter replayed twice

    state.recent = _slide(state.recent + [entry], VELOCITY_WINDOW_MS)
    if txn["type"] == "CASH_DEPOSIT" and STRUCTURING_FLOOR <= txn["amount"] < REPORTING_THRESHOLD:
        state.deposits.append(entry)
    state.deposits = _slide(state.deposits, STRUCTURING_WINDOW_MS, now=txn["event_time_ms"])

    alerts = []
    for rule, window, needed in (
        ("VELOCITY", state.recent, VELOCITY_COUNT),
        ("STRUCTURING", state.deposits, STRUCTURING_COUNT),
    ):
        if len(window) < needed:
            if rule in state.firing:
                state.firing.remove(rule)
        elif rule not in state.firing:
            state.firing.append(rule)  # one alert per burst, not one per extra transaction
            alerts.append(_alert(rule, txn, window))
    return alerts


def _slide(entries: list, window_ms: int, now: int = 0) -> list:
    """Drop entries older than the window, measured from the newest event."""
    newest = max([now] + [entry[1] for entry in entries])
    return [entry for entry in entries if entry[1] > newest - window_ms]


def _alert(rule: str, txn: dict, window: list) -> dict:
    return {
        # Built from the trigger, so processing the same transaction again gives the same ID.
        "alert_id": str(uuid.uuid5(uuid.NAMESPACE_OID, f"{rule}:{txn['transaction_id']}")),
        "rule": rule,
        "account_id": txn["account_id"],
        "triggered_by": txn["transaction_id"],
        "event_time_ms": txn["event_time_ms"],
        "transaction_count": len(window),
        "total_amount": sum(Decimal(entry[2]) for entry in window),
        "transaction_ids": [entry[0] for entry in window],
    }
