-- Special migration handled in finance_cli.db. Copies new rows and reconciles
-- legacy-sourced facts against the current table before retiring it.
-- Dropping the table also removes any user-defined triggers attached to it.
DROP TRIGGER IF EXISTS _sync_log_tax_config_insert;
DROP TRIGGER IF EXISTS _sync_log_tax_config_update;
DROP TRIGGER IF EXISTS _sync_log_tax_config_delete;
DROP TABLE IF EXISTS tax_config;
DELETE FROM _sync_changelog WHERE table_name = 'tax_config';
