-- Interest income gets its own income category, so a 1099-INT reconciles against the rows categorized as interest.
-- New ledgers get it from the canonical category seed; this adds it to ledgers seeded before it existed.
INSERT INTO categories (id, name, parent_id, level, is_income, is_system, sort_order)
SELECT lower(hex(randomblob(16))), 'Income: Interest', p.id, 1, 1, 1, 0
  FROM (
        SELECT id
          FROM categories
         WHERE lower(trim(name)) = 'income'
         ORDER BY rowid ASC
         LIMIT 1
       ) AS p
 WHERE NOT EXISTS (
           SELECT 1
             FROM categories c
            WHERE lower(trim(c.name)) = 'income: interest'
       );
