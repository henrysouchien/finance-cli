-- Special migration handled in finance_cli.db (_apply_tax_config_to_profile_migration).
-- Copies legacy tax_config rows into tax_profile as needs_reconfirm facts.
-- Idempotent: ids are deterministic ('legacy-<year>-<fact_key>'), and a (tax_year,
-- fact_key) that already has a live fact is never overwritten or duplicated.
--
-- The key mapping below mirrors finance_cli.tax_profile.LEGACY_KEY_MAP (guarded by
-- test_migration_091_tax_config_to_profile.py). Unmapped legacy keys are kept
-- reversibly under the 'legacy.' prefix. Integer-typed keys become JSON numbers when
-- the stored text is a plain non-negative integer, otherwise a JSON string.

INSERT OR IGNORE INTO tax_profile (
    id, tax_year, fact_key, value_json, status, source, evidence_json
)
SELECT
    'legacy-' || m.tax_year || '-' || m.fact_key,
    m.tax_year,
    m.fact_key,
    CASE
        WHEN m.is_int_key
             AND length(trim(m.config_value, ' ' || char(9) || char(10) || char(11) || char(12) || char(13))) BETWEEN 1 AND 15
             AND trim(m.config_value, ' ' || char(9) || char(10) || char(11) || char(12) || char(13)) NOT GLOB '*[^0-9]*'
        THEN CAST(CAST(trim(m.config_value, ' ' || char(9) || char(10) || char(11) || char(12) || char(13)) AS INTEGER) AS TEXT)
        ELSE json_quote(m.config_value)
    END,
    'needs_reconfirm',
    'legacy_config',
    json_object('legacy_config_key', m.config_key)
FROM (
    SELECT
        tc.tax_year AS tax_year,
        tc.config_key AS config_key,
        tc.config_value AS config_value,
        CASE tc.config_key
            WHEN 'home_office_method' THEN 'home_office.method'
            WHEN 'home_office_sqft' THEN 'home_office.office_sqft'
            WHEN 'home_total_sqft' THEN 'home_office.total_sqft'
            WHEN 'filing_status' THEN 'identity.filing_status'
            WHEN 'state' THEN 'identity.state'
            WHEN 'health_insurance_monthly_cents' THEN 'health.insurance_monthly_cents'
            WHEN 'w2_wages_cents' THEN 'income.w2_wages_cents'
            WHEN 'mileage_method' THEN 'business.mileage_method'
            WHEN 'analysis_salary_override_cents' THEN 'business.analysis_salary_override_cents'
            ELSE 'legacy.' || tc.config_key
        END AS fact_key,
        tc.config_key IN (
            'home_office_sqft',
            'home_total_sqft',
            'health_insurance_monthly_cents',
            'w2_wages_cents',
            'analysis_salary_override_cents'
        ) AS is_int_key
    FROM tax_config tc
) AS m
WHERE NOT EXISTS (
    SELECT 1
      FROM tax_profile tp
     WHERE tp.tax_year = m.tax_year
       AND tp.fact_key = m.fact_key
       AND tp.supersedes_id IS NULL
);
