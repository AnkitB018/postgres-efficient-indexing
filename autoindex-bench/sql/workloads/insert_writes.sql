-- pgbench script: insert 100 rows into ai_writes in one transaction.
INSERT INTO ai_writes (email, payload)
SELECT md5(random()::text), repeat('y', 60) FROM generate_series(1, 100);