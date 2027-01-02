# Autoindex benchmark

Measures what adaptive indexing does on a real workload and writes a report.

## Run

```bash
cd autoindex-bench
python3 run_benchmark.py --quick     # first time: checks everything works (about 20 min)
python3 run_benchmark.py             # full run: 5M-row table, 3 repeats (about 1 hour)
```

Needs: the autoindex server running (with `enable_autoindex`), `PGDATA` set, your build's
`bin` folder in `PATH` (psql, pgbench, pg_ctl), about 5 GB free disk. The script restarts the
server between scenarios and restores the settings at the end.

## Scenarios

| | What it shows |
|---|---|
| S1 | Speedup: same lookups with autoindex off, on, and with a manual index |
| S2 | Selectivity: which filters get an index (1 row, 10 rows, 1%, 5%, 25%, small table) |
| S3 | Write-heavy: an index under a stream of inserts is dropped; insert speed before/after |
| S4 | Unused: time from last use until the index is dropped |
| S5 | Workload shift: queries move from customer_id to email |
| S6 | Overhead: fast queries autoindex can't help, off vs on |

## Results

`results/<date_time>/`:
- `report.html` – tables and charts (open in a browser)
- `summary.txt` – the same tables as plain text
- `csv/` – every number, one file per scenario
- `charts/` – the charts as SVG files
- `server_log_autoindex.txt` – every autoindex decision from the server log
- `raw/` – pgbench output and per-second logs

## Options

`--scale 10` (10M rows), `--repeat 5`, `--clients 8`, `--only S1,S3`, `--skip-setup`
(reuse tables), `--drop-tables`, `--port`, `--pgdata`, `--bindir`. See `--help`.