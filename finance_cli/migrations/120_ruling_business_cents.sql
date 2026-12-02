-- Implemented in finance_cli.db so the synced rulings triggers are recreated from the live table schema after the
-- column is added. A ruling scoped to one transaction may carry its exact business share in cents instead of a
-- percentage (a $400 share of a $650 check has no exact basis-point form); never both.

ALTER TABLE rulings ADD COLUMN business_cents INTEGER
    CHECK (business_cents IS NULL OR (business_cents > 0 AND business_pct_bp IS NULL));
