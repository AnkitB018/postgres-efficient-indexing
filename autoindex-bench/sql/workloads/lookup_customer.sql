-- pgbench script: look up one customer's orders (about 10 rows).
-- :customers is passed by the runner with -D customers=N
\set c random(1, :customers)
SELECT id, amount, status FROM ai_orders WHERE customer_id = :c;