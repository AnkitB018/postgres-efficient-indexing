-- Autoindex benchmark: test tables.
-- Run by run_benchmark.py as:  psql -v rows=5000000 -v small_rows=5000 -v write_rows=1000000 -f setup.sql
-- Values are computed from the row number, so every run gets exactly the same data.

\set ON_ERROR_STOP on
SET client_min_messages = warning;
SET max_parallel_maintenance_workers = 0;

DROP TABLE IF EXISTS ai_orders, ai_small, ai_writes;

-- Main table: :rows rows. One column per selectivity level.
--   email        unique          -> a lookup matches 1 row
--   customer_id  rows/10 values  -> about 10 rows
--   region       100 values      -> 1% of rows
--   category     20 values       -> 5% of rows
--   status       4 values        -> 25% of rows (too many for an index)
CREATE TABLE ai_orders (
    id          bigint      NOT NULL,
    customer_id integer     NOT NULL,
    email       text        NOT NULL,
    region      integer     NOT NULL,
    category    integer     NOT NULL,
    status      text        NOT NULL,
    amount      numeric(10,2) NOT NULL,
    created_at  timestamptz NOT NULL,
    note        text
);

INSERT INTO ai_orders
SELECT g,
       (abs(hashint8(g)) % greatest(:rows / 10, 1)) + 1,
       md5(g::text),
       g % 100,
       g % 20,
       (ARRAY['pending', 'paid', 'shipped', 'delivered'])[g % 4 + 1],
       (abs(hashint8(g * 7)) % 100000) / 100.0,
       timestamptz '2025-01-01' + (g % 31536000) * interval '1 second',
       repeat('x', 40)
FROM generate_series(1, :rows) AS g;

ALTER TABLE ai_orders ADD PRIMARY KEY (id);   -- a normal index people already have

-- Small table: below AUTOINDEX_MIN_ROWS, so autoindex must leave it alone.
CREATE TABLE ai_small AS
SELECT g AS id, g % 100 AS region, (abs(hashint8(g)) % 100000) / 100.0 AS amount,
       (ARRAY['pending', 'paid', 'shipped', 'delivered'])[g % 4 + 1] AS status
FROM generate_series(1, :small_rows) AS g;

-- Write-test table: gets an autoindex on email, then a stream of inserts.
CREATE TABLE ai_writes (
    id      bigint GENERATED ALWAYS AS IDENTITY,
    email   text NOT NULL,
    payload text
);
INSERT INTO ai_writes (email, payload)
SELECT md5('w' || g::text), repeat('y', 60)
FROM generate_series(1, :write_rows) AS g;

VACUUM (ANALYZE) ai_orders;
VACUUM (ANALYZE) ai_small;
VACUUM (ANALYZE) ai_writes;