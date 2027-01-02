-- pgbench script: look up one order by email (1 row).
-- md5('123') is a constant the planner folds, so autoindex sees "email = <value>".
\set i random(1, :rows)
SELECT id, amount, status FROM ai_orders WHERE email = md5(:i::text);