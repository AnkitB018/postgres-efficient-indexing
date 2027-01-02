-- pgbench script: a fast seq scan that autoindex checks fully, then skips
-- ("table too small") and writes a LOG line. The worst case for overhead.
\set r random(0, 99)
SELECT count(*) FROM ai_small WHERE region = :r;