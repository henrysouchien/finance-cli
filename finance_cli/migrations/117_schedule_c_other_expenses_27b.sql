-- From TY2025 Schedule C reports other expenses (from line 48) on line 27b; line 27a is the energy efficient
-- commercial buildings deduction (IRS Instructions for Schedule C (2025), What's New). Migration 020 and the
-- category seed placed the seeded Software & Subscriptions row on 27a for TY2025 and TY2026.
-- Moves only rows still at that shipped default (that category, label 'Other expenses', line 27a); a row the user
-- remapped to another line or label, or another category the user put on 27a, is left as it is. Idempotent.
-- A filing snapshot frozen before this runs is not rewritten: its payload names schedule_c.line_27a, the current
-- export names schedule_c.line_27b, so `tax filing-export --verify <snapshot id>` (and `tax readiness`) reports it
-- stale until it is re-frozen.
UPDATE schedule_c_map
   SET line_number = '27b'
 WHERE tax_year IN (2025, 2026)
   AND line_number = '27a'
   AND schedule_c_line = 'Other expenses'
   AND category_id IN (SELECT id FROM categories WHERE lower(trim(name)) = 'software & subscriptions');
