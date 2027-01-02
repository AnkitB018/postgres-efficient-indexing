# Adaptive Indexing for PostgreSQL 18

**PostgreSQL that creates and removes its own indexes.** This fork adds adaptive indexing to the PostgreSQL 18 source: the server watches for repeated sequential scans, builds a B-tree index once it would pay for itself, and drops it again when it stops being used or slows down writes. Nobody needs to touch it.

## Why it helps

Choosing indexes by hand is guesswork: too few and queries scan whole tables, too many and every insert pays for indexes nobody uses. Here the database decides from its real workload, using the planner's own cost estimates:

- **Builds only when it pays off:** an index is created once the estimated time it would have saved adds up to more than the cost of building it.
- **Forgets old traffic:** savings fade with a 5-minute half-life, so a burst of queries an hour ago doesn't trigger a build today.
- **Cleans up after itself:** indexes it created are dropped if unused, or if the table receives far more writes than the index gets reads.
- **Stays out of the way:** small tables, columns that match many rows, columns that already have an index, `EXPLAIN` and system catalogs are all skipped. Indexes are built and dropped by a background worker, never inside your query.

## Quick start

```bash
# 1. Get the code (the default branch has the feature)
git clone --depth 1 https://github.com/AnkitB018/postgres-efficient-indexing.git
cd postgres-efficient-indexing

# 2. Build and install
./configure --prefix=$HOME/pg18          # on macOS you may need: --without-icu
make -j8 && make install
export PATH=$HOME/pg18/bin:$PATH

# 3. Create a data directory, set a port, start the server
initdb -D $HOME/pgdata_18
echo "port = 9432" >> $HOME/pgdata_18/postgresql.conf
pg_ctl -D $HOME/pgdata_18 -l $HOME/pgdata_18/server.log start

# 4. The worker manages the database named "dev"
createdb -p 9432 dev
psql -p 9432 dev
```

**Try it:**
```sql
CREATE TABLE people AS
  SELECT g AS id, g % 100 AS age, md5(g::text) AS name
  FROM generate_series(1, 100000) g;
ANALYZE people;

-- run this about 5 times
SELECT * FROM people WHERE name = md5('42');

-- after ~10 seconds:
\di autoidx_*
EXPLAIN SELECT * FROM people WHERE name = md5('42');   -- now uses the index
```
Watch the decisions with `tail -f $HOME/pgdata_18/server.log` (lines start with `autoindex:`).

**pgAdmin:** register a server with host `localhost`, port `9432`, database `dev`, and your computer's username as the user (no password by default).

## Results

Benchmarked on an Apple M4 (16 GB) with a 5-million-row table (873 MB), 4 concurrent clients, parallel
scans off. Each case compares autoindex **off**, **on**, and a **hand-made index**; median of 3 runs.
Full report and charts: [`autoindex-bench/`](autoindex-bench/).

| Lookup | Without index | With autoindex | Hand-made index | Index appeared after | Speedup(Without index vs autoindex)
|---|---|---|---|---|---|
| `customer_id = ?` (~10 rows) | 799 ms | 0.12 ms | 0.13 ms | 5 scans (13 s) | 6582x
| `email = ?` (1 row) | 1,009 ms | 0.08 ms | 0.08 ms | 5 scans (21 s) | 13142x

- **As fast as a hand-made index, with no one creating it.** Repeated lookups went from about a second to
  under a millisecond, and the index appeared after just 5 slow queries.
- **It only builds indexes that pay off.** Filters matching 1 row, 10 rows, 1% and 5% of the table got
  indexes. The less selective the filter, the more scans it took to earn one (5, 5, 9 and 14). Filters
  matching 25% of rows and tiny tables were correctly skipped.
- **It cleans up.** Unused indexes were dropped 137 s after their last use. On a table receiving
  9.6 million inserts against only 30 index lookups, the index was dropped and insert throughput rose
  from 62,200 to 174,200 rows/s (2.8×).
- **It follows the workload.** When queries switched from `customer_id` to `email`, a new index appeared
  14 s later, and the now unused one was removed once its grace period had passed.
- **Low overhead.** No measurable cost on queries it rejects early. The worst case, a fast query on a
  small table that is fully checked and logged, was 4.2% slower, mostly from writing a log line per query.

Timings use the test settings in `autoindex.h` (worker every 10 s, 2-minute grace period). Reproduce with
`python3 autoindex-bench/run_benchmark.py`. Read the README file in autoindex-bench folder for more info to run benchmarks.

## How it works

```
 query ──► SeqScan starts ──► observer: would an index help?
                                   │ estimated savings
                                   ▼
                     tracker in shared memory (per table + column)
                        savings fade with a 5-minute half-life
                                   │ savings ≥ build cost
                                   ▼
              background worker ──► CREATE INDEX autoidx_<table>_<col>
                                   │ every 30 s
                                   ▼
               cleanup ──► DROP INDEX if unused or write-heavy
```

1. **Observer** (inside the executor): when a sequential scan starts with a filter like `col = value`, it reads the planner's estimates (rows matched, scan cost), estimates what an index scan would cost, and records the difference as *savings*.
2. **Tracker** (shared memory, shared by all connections): adds up savings per table and column, with decay. Once the total exceeds the estimated cost of building the index, the column is marked for building.
3. **Worker** (a background process): every 10 seconds it builds any marked index, then labels it with a comment holding its creation time and the table's write count at that moment.
4. **Cleanup** (same worker, every 30 seconds): after a 2-minute grace period, drops its own indexes that haven't been used for 2 minutes, or whose table had more than 1,000 writes per index scan since the index was built.

## What I changed

All changes: [compare with PostgreSQL 18](https://github.com/AnkitB018/postgres-efficient-indexing/compare/REL_18_STABLE...<antro-adaptive-index>)

**New files**

| File | Purpose |
|---|---|
| [`src/include/executor/autoindex.h`](src/include/executor/autoindex.h) | Settings (thresholds, timings) and shared declarations |
| [`src/backend/executor/autoindex.c`](src/backend/executor/autoindex.c) | Observer: checks each sequential scan, filters candidates, computes savings and build cost |
| [`src/backend/executor/autoindex_shmem.c`](src/backend/executor/autoindex_shmem.c) | Tracker: shared-memory hash table with a lock, decay and build states |
| [`src/backend/executor/autoindex_worker.c`](src/backend/executor/autoindex_worker.c) | Background worker: builds indexes and drops unused or write-heavy ones |

**Hooks into existing PostgreSQL code** (one or two lines each)

| File | Change |
|---|---|
| `src/backend/executor/nodeSeqscan.c` | Call the observer when a sequential scan starts |
| `src/backend/storage/ipc/ipci.c` | Reserve and create the tracker's shared memory |
| `src/backend/postmaster/postmaster.c` | Register the background worker at startup |
| `src/backend/postmaster/bgworker.c` | Let PostgreSQL find the worker's entry function |
| `src/backend/executor/Makefile`, `meson.build` | Compile the new files |

**Design choices**
- **The planner's estimates, not my own:** selectivity and scan cost come from the plan, so decisions match how PostgreSQL itself sees the query.
- **Builds outside the query:** the observer only records numbers; the slow work happens in the worker, with a lock timeout so it never blocks your tables for long.
- **Only drops what it built:** indexes are recognised by their `autoidx_` name *and* the comment label, and indexes behind a constraint are never dropped.
- **Parallel scans skipped:** each parallel worker sees only part of the table, so its estimates would be misleading.

## Limitations

Single-column indexes for equality filters (`col = value`) only; settings are compile-time constants in `autoindex.h`; one database (`dev`) is managed; the tracker's counts reset when the server restarts.

---
The original PostgreSQL README is in [README.postgresql.md](README.postgresql.md).