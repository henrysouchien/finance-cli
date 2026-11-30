-- Implemented in finance_cli.db so synced plaid_items triggers can be
-- recreated from the live table schema after adding nullable link_days_requested.
-- Existing items retain NULL: their original requested history window is unknown.

ALTER TABLE plaid_items ADD COLUMN link_days_requested INTEGER;
