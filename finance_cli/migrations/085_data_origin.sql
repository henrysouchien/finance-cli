-- Implemented in finance_cli.db to check for existing columns and regenerate
-- mileage_log and contractors sync changelog triggers from the live schema.
-- Existing rows remain user data; seed/demo marking requires explicit approval.

ALTER TABLE mileage_log ADD COLUMN data_origin
    TEXT NOT NULL DEFAULT 'user' CHECK(data_origin IN ('user','seed','demo'));
ALTER TABLE contractors ADD COLUMN data_origin
    TEXT NOT NULL DEFAULT 'user' CHECK(data_origin IN ('user','seed','demo'));
