-- Postgres does not index a foreign key on its own. Without this, the lookup by
-- transaction hash scans all of bridge_transfers.
CREATE INDEX IF NOT EXISTS idx_bt_transaction_id
    ON bridge_transfers (transaction_id);

-- The reconciliation poll selects transactions by block time.
CREATE INDEX IF NOT EXISTS idx_transactions_timestamp
    ON transactions (timestamp);