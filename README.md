# kafka-fraud-detector

[![tests](https://github.com/MuhammAli786/kafka-fraud-detector/actions/workflows/test.yml/badge.svg)](https://github.com/MuhammAli786/kafka-fraud-detector/actions/workflows/test.yml)

Real-time transaction monitoring on a 3-broker Kafka cluster. It reads payments, flags two fraud patterns, and counts every payment exactly once, even when a detector is killed halfway through its work.

All data is generated. No real accounts or payments are involved.

```mermaid
flowchart LR
    G[generator] -->|Avro| T[(transactions)]
    T --> D[detector]
    D -->|alerts| A[(alerts)]
    D -->|account state| S[(fraud-state<br/>compacted)]
    S -.->|restore after a restart| D
    D -->|broken records| Q[(transactions.dlq)]
    Q -.->|replay| T
    A --> K[sink] --> P[(Postgres)]
```

## The rules

| Rule | Fires when one account has |
|---|---|
| `VELOCITY` | 5 or more transactions within 2 minutes |
| `STRUCTURING` | 3 or more cash deposits of $8,000 to $9,999.99 within 24 hours, just under a $10,000 reporting threshold |

Each burst raises one alert, not one per extra transaction. Windows use the time inside the transaction, so a slow or restarted detector gives the same answer.

## Run it

You need Docker (about 2 GB of free memory) and [uv](https://docs.astral.sh/uv/).

```bash
docker compose up -d --wait
uv sync
uv run fraud topics
uv run fraud generate --count 50000
uv run fraud detect --idle-exit 5     # leave out --idle-exit to run until Ctrl+C
uv run fraud sink --idle-exit 5
uv run fraud lag                      # add --watch 2 for a live view
docker compose exec postgres psql -U fraud -c "SELECT rule, count(*) FROM alerts GROUP BY rule"
```

To share the work, start a second detector with its own name: `uv run fraud detect --instance 2`.
To send broken records through again after a fix: `uv run fraud replay`.
`docker compose down -v` removes everything.

## How exactly-once works

For each batch, one Kafka transaction holds the alerts, the dead letters, the changed account state and the input offsets. They all commit or none do.

- **A detector dies.** Its replacement rebuilds account state from the compacted `fraud-state` topic and continues from the committed offset. The two always match because they were committed together.
- **A transaction was left open.** Restarting with the same instance name makes Kafka abort it. Readers use `read_committed`, so they never see it.
- **The sink dies.** Postgres commits before Kafka does, so some alerts may arrive twice. An alert's ID is derived from the transaction that triggered it, and the primary key ignores the repeat.
- **A broker dies.** Topics have 3 replicas and need 2 for a write, so the cluster keeps working with one broker down.

## Tests

```bash
uv run pytest                   # rules only, no Docker needed
uv run pytest -m integration    # needs the stack running
```

The main integration test sends 60,000 transactions, kills the detector with `SIGKILL` twice, then compares the published alerts with the answer worked out without Kafka. They must match exactly, with nothing missing and nothing duplicated.

## Measured

One run on an Apple M1 Pro, with all 3 brokers in Docker limited to 3.8 GB of memory:

| What | Result |
|---|---|
| Generator | 200,210 records in 2.7 s, about 75,000/s |
| One detector, exactly-once | 200,210 records in 35.5 s, about 5,600/s |
| Two detectors, one broker killed mid-run | 100,102 records, all 75 expected alerts, none missing or extra |

## Limits

- The Kafka cluster has no encryption or login, and the Postgres password is a local default. This is a demo setup.
- The rules are simple thresholds, not a tuned model.
- A replayed transaction that is older than the account's current window is accepted, but cannot trigger an alert for the past.
- Replay is at-least-once. The rules skip a transaction ID they already hold in a window.
- On macOS, iCloud can hide files inside `.venv`, which causes `No module named 'fraud_detector'`. Run `export UV_NO_EDITABLE=1` and `uv sync --reinstall-package kafka-fraud-detector`.
