-- pgbench script: a fast seq scan that autoindex rejects silently (">" is not equality).
\set a random(1, 900)
SELECT count(*) FROM ai_small WHERE amount > :a;