-- Pattern A source table: core-banking accounts.
-- Created by producer/seed_accounts.py at runtime too; kept here for reference.
CREATE TABLE IF NOT EXISTS accounts (
    account_id    INTEGER PRIMARY KEY,
    customer_name VARCHAR(120)  NOT NULL,
    account_type  VARCHAR(20)   NOT NULL,   -- CHECKING / SAVINGS / CREDIT
    balance       NUMERIC(14,2) NOT NULL DEFAULT 0,
    status        VARCHAR(16)   NOT NULL DEFAULT 'ACTIVE',
    updated_at    TIMESTAMP     NOT NULL DEFAULT now()
);

-- Needed so Debezium UPDATE/DELETE events carry the full row for the sink.
ALTER TABLE accounts REPLICA IDENTITY FULL;
