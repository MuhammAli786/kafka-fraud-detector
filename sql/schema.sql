CREATE TABLE IF NOT EXISTS alerts (
    alert_id          uuid PRIMARY KEY,      -- same trigger always gives the same ID, so replays cannot duplicate a row
    rule              text        NOT NULL,
    account_id        text        NOT NULL,
    triggered_by      text        NOT NULL,
    event_time        timestamptz NOT NULL,
    transaction_count integer     NOT NULL,
    total_amount      numeric(14, 2) NOT NULL,
    transaction_ids   text[]      NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alerts_account_idx ON alerts (account_id, event_time);
