#!/usr/bin/env python3
"""
Autoindex benchmark for the adaptive-indexing PostgreSQL 18 build.

Runs six scenarios against the server, writes raw CSV files, a plain-text
summary and an HTML report with charts into results/<date_time>/.
Needs only Python 3.8+ and the psql / pgbench / pg_ctl programs of your build.

    python3 run_benchmark.py                 # full run (about 1 hour)
    python3 run_benchmark.py --quick         # small tables, short runs (about 20 min)
    python3 run_benchmark.py --help          # all options

Scenarios
    S1  Speedup: the same lookups with autoindex off, on, and with a manual index
    S2  Selectivity: which filters get an index (1 row ... 25% of rows, small table)
    S3  Write-heavy: an autoindex under a stream of inserts gets dropped
    S4  Unused indexes: time from last use until the index is dropped
    S5  Workload shift: queries move from one column to another
    S6  Overhead: cost of the observer on queries it can't help
"""

import argparse
import csv
import datetime
import glob
import html
import os
import platform
import random
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
SQL_DIR = os.path.join(HERE, "sql")
WORK_DIR = os.path.join(SQL_DIR, "workloads")

# Defaults = the values in your autoindex.h. Read again from the header if it is found.
HEADER_DEFAULTS = {
    "AUTOINDEX_NAPTIME_MS": 10000,
    "AUTOINDEX_DATABASE": "dev",
    "AUTOINDEX_MIN_ROWS": 10000,
    "AUTOINDEX_MAX_SELECTIVITY": 0.10,
    "AUTOINDEX_DECAY_HALFLIFE_S": 100,
    "AUTOINDEX_CLEANUP_EVERY_S": 30,
    "AUTOINDEX_UNUSED_GRACE_S": 120,
    "AUTOINDEX_MAX_WRITES_PER_USE": 1000,
}


# =============================================================== small helpers
T_START = time.time()


def say(msg):
    el = int(time.time() - T_START)
    print("[%s +%02d:%02d] %s" % (datetime.datetime.now().strftime("%H:%M:%S"), el // 60, el % 60, msg), flush=True)


def write_csv(path, header, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        for r in rows:
            w.writerow(r)


def fmt_ms(x):
    if x is None:
        return "-"
    if x >= 100:
        return "%.0f ms" % x
    if x >= 10:
        return "%.1f ms" % x
    return "%.2f ms" % x


def fmt_s(x):
    return "-" if x is None else "%.0f s" % x


def fmt_x(x):
    if x is None:
        return "-"
    return "%.0fx" % x if x >= 10 else "%.1fx" % x


def median_or_none(values):
    v = [x for x in values if x is not None]
    return statistics.median(v) if v else None


def text_table(headers, rows):
    rows = [["-" if c is None else str(c) for c in r] for r in rows]
    widths = [max(len(str(h)), *(len(r[i]) for r in rows)) if rows else len(str(h)) for i, h in enumerate(headers)]
    line = "  ".join(str(h).ljust(w) for h, w in zip(headers, widths))
    out = [line, "  ".join("-" * w for w in widths)]
    for r in rows:
        out.append("  ".join(c.ljust(w) for c, w in zip(r, widths)))
    return "\n".join(out)


def read_header(path):
    vals = dict(HEADER_DEFAULTS)
    if path and os.path.exists(path):
        for line in open(path):
            m = re.match(r'\s*#define\s+(AUTOINDEX_\w+)\s+("?[^\s"/]+"?)', line)
            if m and m.group(1) in vals:
                v = m.group(2).strip('"')
                try:
                    v = float(v) if "." in v else int(v)
                except ValueError:
                    pass
                vals[m.group(1)] = v
        vals["_source"] = path
    else:
        vals["_source"] = "built-in defaults (header not found)"
    return vals


# =============================================================== talking to PostgreSQL
class PG:
    def __init__(self, a):
        self.a = a
        self.bin = lambda name: os.path.join(a.bindir, name) if a.bindir else name
        self.conn = ["-p", str(a.port), "-d", a.dbname]
        if a.host:
            self.conn += ["-h", a.host]
        if a.user:
            self.conn += ["-U", a.user]
        self.log_path = os.path.join(a.pgdata, "server.log")

    # one query, returns a list of rows (lists of strings)
    def query(self, sql, timeout=600):
        r = subprocess.run([self.bin("psql"), "-X", "-q", "-A", "-t", "-F", "|", "-v", "ON_ERROR_STOP=1"]
                           + self.conn + ["-c", sql], capture_output=True, text=True, timeout=timeout)
        if r.returncode != 0:
            raise RuntimeError("psql failed: %s\n%s" % (sql[:200], r.stderr.strip()))
        return [line.split("|") for line in r.stdout.splitlines() if line != ""]

    def value(self, sql):
        rows = self.query(sql)
        return rows[0][0] if rows else None

    # run several statements in one session with \timing; returns the time of each in ms
    def timed_statements(self, statements, timeout=3600):
        script = "\\timing on\n" + "\n".join(statements) + "\n"
        r = subprocess.run([self.bin("psql"), "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1"] + self.conn,
                           input=script, capture_output=True, text=True, timeout=timeout)
        if r.returncode != 0:
            raise RuntimeError("psql failed:\n" + r.stderr.strip())
        return [float(m.group(1)) for m in re.finditer(r"^Time: ([0-9.]+) ms", r.stdout, re.M)]

    def run_file(self, path, variables, timeout=7200):
        cmd = [self.bin("psql"), "-X", "-q", "-v", "ON_ERROR_STOP=1"] + self.conn + ["-f", path]
        for k, v in variables.items():
            cmd += ["-v", "%s=%s" % (k, v)]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if r.returncode != 0:
            raise RuntimeError("psql -f %s failed:\n%s" % (path, r.stderr.strip()))

    def set_autoindex(self, on):
        want = "on" if on else "off"
        self.query("ALTER SYSTEM SET enable_autoindex = %s" % want)
        self.query("SELECT pg_reload_conf()")
        for _ in range(50):
            if self.value("SHOW enable_autoindex") == want:
                break
            time.sleep(0.1)
        time.sleep(1.0)            # let the worker process the reload too

    def restart(self):
        r = subprocess.run([self.bin("pg_ctl"), "-D", self.a.pgdata, "-l", self.log_path, "-w", "-t", "120",
                            "restart", "-m", "fast"], capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError("pg_ctl restart failed:\n" + r.stdout + r.stderr)
        for _ in range(60):
            try:
                self.value("SELECT 1")
                return
            except Exception:
                time.sleep(1)
        raise RuntimeError("server did not come back after restart")

    def log_offset(self):
        try:
            return os.path.getsize(self.log_path)
        except OSError:
            return 0

    def log_since(self, offset):
        try:
            with open(self.log_path, errors="replace") as f:
                f.seek(offset)
                return f.read().splitlines()
        except OSError:
            return []

    def autoindexes(self):
        """Current autoindex indexes: {index_name: (table, column)}"""
        rows = self.query(
            "SELECT i.relname, t.relname, a.attname FROM pg_index x "
            "JOIN pg_class i ON i.oid = x.indexrelid JOIN pg_class t ON t.oid = x.indrelid "
            "JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.indkey[0] "
            "WHERE i.relname LIKE 'autoidx\\_%'", timeout=30)
        return {r[0]: (r[1], r[2]) for r in rows}

    def drop_test_indexes(self):
        for (name,) in self.query("SELECT quote_ident(indexname) FROM pg_indexes "
                                  "WHERE indexname LIKE 'autoidx\\_%' OR indexname LIKE 'ai\\_manual\\_%'"):
            self.query("DROP INDEX IF EXISTS %s" % name)


class IndexWatcher(threading.Thread):
    """Checks once per second which autoidx_ indexes exist and records when they appear or vanish."""

    def __init__(self, pg, t0, interval=1.0):
        super().__init__(daemon=True)
        self.pg, self.t0, self.interval = pg, t0, interval
        self.stop_flag = threading.Event()
        self.events = []            # (seconds, "created"/"dropped", index, table, column)
        self.current = {}
        try:
            self.current = {k: v for k, v in pg.autoindexes().items()}
        except Exception:
            pass

    def run(self):
        while not self.stop_flag.is_set():
            try:
                now_set = self.pg.autoindexes()
                t = time.time() - self.t0
                for n, (tb, col) in now_set.items():
                    if n not in self.current:
                        self.events.append((t, "created", n, tb, col))
                for n, (tb, col) in list(self.current.items()):
                    if n not in now_set:
                        self.events.append((t, "dropped", n, tb, col))
                self.current = now_set
            except Exception:
                pass
            self.stop_flag.wait(self.interval)

    def stop(self):
        self.stop_flag.set()
        self.join(timeout=10)

    def first(self, kind, table=None, column=None):
        for e in self.events:
            if e[1] == kind and (table is None or e[3] == table) and (column is None or e[4] == column):
                return e[0]
        return None


# =============================================================== pgbench
def run_pgbench(pg, a, script, seconds, raw_dir, tag, variables=None, clients=None, t0=None):
    """Runs pgbench for `seconds` and returns (summary dict, per-second rows).
    Per-second rows: [second, transactions, mean_ms, min_ms, max_ms], seconds counted from t0."""
    clients = clients or a.clients
    threads = max(1, min(clients, a.threads))
    prefix = os.path.join(raw_dir, tag)
    cmd = [pg.bin("pgbench"), "-n", "-c", str(clients), "-j", str(threads), "-T", str(int(seconds)),
           "-f", script, "-l", "--aggregate-interval=1", "--log-prefix=" + prefix] + pg.conn[:2]
    if a.host:
        cmd += ["-h", a.host]
    if a.user:
        cmd += ["-U", a.user]
    for k, v in (variables or {}).items():
        cmd += ["-D", "%s=%s" % (k, v)]
    cmd += [a.dbname]
    if t0 is None:
        t0 = time.time()
    r = subprocess.run(cmd, capture_output=True, text=True, cwd=raw_dir, timeout=seconds + 600)
    with open(prefix + ".out.txt", "w") as f:
        f.write(" ".join(cmd) + "\n\n" + r.stdout + "\n" + r.stderr)
    if r.returncode != 0:
        raise RuntimeError("pgbench failed (%s):\n%s" % (tag, r.stderr.strip()[-2000:]))
    buckets = {}
    for path in glob.glob(prefix + ".*"):
        if path.endswith(".out.txt"):
            continue
        with open(path) as f:
            for line in f:
                p = line.split()
                if len(p) < 6:
                    continue
                sec, n, s = int(p[0]), int(p[1]), float(p[2])
                b = buckets.setdefault(sec, [0, 0.0, float("inf"), 0.0])
                b[0] += n
                b[1] += s
                if n:
                    b[2] = min(b[2], float(p[4]))
                    b[3] = max(b[3], float(p[5]))
    rows = []
    for sec in sorted(buckets):
        n, s, mn, mx = buckets[sec]
        rows.append([round(sec - t0, 1), n, (s / n / 1000.0) if n else None,
                     (mn / 1000.0) if n else None, (mx / 1000.0) if n else None])
    tps = re.search(r"tps = ([0-9.]+)", r.stdout)
    lat = re.search(r"latency average = ([0-9.]+) ms", r.stdout)
    total = re.search(r"number of transactions actually processed: (\d+)", r.stdout)
    summary = {"tps": float(tps.group(1)) if tps else None,
               "latency_ms": float(lat.group(1)) if lat else None,
               "transactions": int(total.group(1)) if total else None}
    return summary, rows


def scans_until_build(log_lines, table, column):
    """The scan count at which the observer's running total first reached the build cost."""
    pat = re.compile(r'"%s"\."%s": .*total (\d+) of (\d+) needed \((\d+) scans\)' % (re.escape(table), re.escape(column)))
    for line in log_lines:
        m = pat.search(line)
        if m and float(m.group(1)) >= float(m.group(2)):
            return int(m.group(3))
    return None


def median_rate(rows, start=None, end=None):
    """(median transactions per second over seconds that had any, number of stalled seconds with none)."""
    sel = [r[1] for r in rows if (start is None or r[0] >= start) and (end is None or r[0] < end)]
    busy = [x for x in sel if x > 0]
    return (statistics.median(busy) if busy else None), len(sel) - len(busy)


def window_stats(rows, start=None, end=None):
    """Weighted mean latency and throughput over per-second rows with start <= second < end."""
    sel = [r for r in rows if r[2] is not None and (start is None or r[0] >= start) and (end is None or r[0] < end)]
    n = sum(r[1] for r in sel)
    if not n:
        return None, None, 0
    mean = sum(r[1] * r[2] for r in sel) / n
    span = max(1.0, len(sel))
    return mean, n / span, n


# =============================================================== the benchmark
class Bench:
    def __init__(self, a):
        self.a = a
        self.pg = PG(a)
        self.h = read_header(a.header)
        self.naptime = self.h["AUTOINDEX_NAPTIME_MS"] / 1000.0
        self.grace = float(self.h["AUTOINDEX_UNUSED_GRACE_S"])
        self.cleanup = float(self.h["AUTOINDEX_CLEANUP_EVERY_S"])
        stamp = datetime.datetime.now().strftime("%Y-%m-%d_%H%M%S")
        self.out = os.path.join(a.results, stamp + ("_quick" if a.quick else ""))
        self.csv = os.path.join(self.out, "csv")
        self.raw = os.path.join(self.out, "raw")
        self.charts = os.path.join(self.out, "charts")
        for d in (self.csv, self.raw, self.charts):
            os.makedirs(d, exist_ok=True)
        self.results = {}
        self.errors = []
        self.log_start = 0
        self.rows = int(a.scale * 1_000_000)
        self.write_rows = max(200_000, self.rows // 5)
        self.small_rows = 5000
        q = a.quick
        self.d = {"off": 20 if q else 60, "on": 75 if q else 150, "manual": 20 if q else 60,
                  "shiftA": 90 if q else 120, "overhead": 15 if q else 30,
                  "repeat": 1 if q else a.repeat, "overhead_rounds": 2 if q else 4}
        self.d["shiftB"] = int(self.grace + 2 * self.cleanup + 60)
        self.d["writes"] = int(self.grace + 2 * self.cleanup + 60)

    # ------------------------------------------------------------- preparation
    def check(self):
        a, pg = self.a, self.pg
        try:
            pg.value("SELECT 1")
        except Exception as e:
            sys.exit("Cannot connect to PostgreSQL on port %s, database %s.\n%s" % (a.port, a.dbname, e))
        try:
            pg.value("SHOW enable_autoindex")
        except Exception:
            sys.exit("This server has no 'enable_autoindex' setting: is it your autoindex build, "
                     "and did you add the on/off switch?")
        if a.dbname != self.h["AUTOINDEX_DATABASE"]:
            sys.exit("The worker only manages database '%s' but --dbname is '%s'."
                     % (self.h["AUTOINDEX_DATABASE"], a.dbname))
        if not os.path.isdir(a.pgdata):
            sys.exit("Data directory not found: %s (use --pgdata or set PGDATA)" % a.pgdata)
        if shutil.which(pg.bin("pgbench")) is None and not os.path.exists(pg.bin("pgbench")):
            sys.exit("pgbench not found. Use --bindir to point at your build's bin folder.")

    def environment(self):
        pg, a = self.pg, self.a
        info = [("Date", datetime.datetime.now().strftime("%Y-%m-%d %H:%M")),
                ("Mode", "quick" if a.quick else "full"),
                ("Machine", "%s %s, %s CPUs" % (platform.system(), platform.machine(), os.cpu_count()))]
        try:
            if platform.system() == "Darwin":
                cpu = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip()
                mem = int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True).stdout.strip())
            else:
                cpu = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), "")
                mem = int(next(l.split()[1] for l in open("/proc/meminfo") if l.startswith("MemTotal"))) * 1024
            info += [("CPU", cpu), ("Memory", "%.1f GB" % (mem / 2 ** 30))]
        except Exception:
            pass
        info.append(("PostgreSQL", pg.value("SELECT version()")))
        for s in ["shared_buffers", "work_mem", "max_parallel_workers_per_gather", "jit", "random_page_cost",
                  "synchronous_commit", "enable_autoindex"]:
            info.append(("setting " + s, pg.value("SHOW " + s)))
        info.append(("pgbench clients / threads", "%d / %d" % (a.clients, a.threads)))
        for k in ["AUTOINDEX_NAPTIME_MS", "AUTOINDEX_MIN_ROWS", "AUTOINDEX_MAX_SELECTIVITY", "AUTOINDEX_DECAY_HALFLIFE_S",
                  "AUTOINDEX_CLEANUP_EVERY_S", "AUTOINDEX_UNUSED_GRACE_S", "AUTOINDEX_MAX_WRITES_PER_USE"]:
            info.append((k, self.h[k]))
        info.append(("autoindex.h read from", self.h["_source"]))
        for t in ["ai_orders", "ai_small", "ai_writes"]:
            r = pg.query("SELECT reltuples::bigint, relpages, pg_size_pretty(pg_total_relation_size(oid)) "
                         "FROM pg_class WHERE relname = '%s'" % t)
            if r:
                info.append(("table " + t, "%s rows, %s pages, %s" % (format(int(r[0][0]), ","), r[0][1], r[0][2])))
        self.env = info
        write_csv(os.path.join(self.csv, "environment.csv"), ["item", "value"], info)

    def setup(self):
        pg = self.pg
        say("Preparing the server: parallel scans and JIT off for fair timings")
        pg.query("ALTER SYSTEM SET max_parallel_workers_per_gather = 0")
        pg.query("ALTER SYSTEM SET jit = off")
        pg.set_autoindex(False)
        self.log_start = pg.log_offset()
        exists = pg.value("SELECT count(*) FROM pg_class WHERE relname IN ('ai_orders','ai_small','ai_writes')")
        have = int(pg.value("SELECT coalesce((SELECT reltuples::bigint FROM pg_class WHERE relname='ai_orders'), -1)"))
        if self.a.skip_setup and exists == "3" and abs(have - self.rows) <= self.rows * 0.02:
            say("Reusing existing test tables (%s rows)" % format(have, ","))
        else:
            say("Creating test tables: ai_orders %s rows, ai_writes %s rows, ai_small %s rows "
                "(this takes a few minutes)" % (format(self.rows, ","), format(self.write_rows, ","),
                                                format(self.small_rows, ",")))
            t = time.time()
            pg.drop_test_indexes()
            pg.run_file(os.path.join(SQL_DIR, "setup.sql"),
                        {"rows": self.rows, "small_rows": self.small_rows, "write_rows": self.write_rows})
            say("Tables ready in %.0f s" % (time.time() - t))
        self.environment()

    def reset(self, autoindex_on):
        """Start from a clean state: no test indexes, empty tracker (restart), warm cache."""
        pg = self.pg
        pg.set_autoindex(False)
        pg.drop_test_indexes()
        pg.restart()
        for t in ["ai_orders", "ai_small", "ai_writes"]:
            pg.query("SELECT count(*) FROM %s" % t)      # no WHERE: the observer ignores it
        pg.set_autoindex(autoindex_on)

    def finish(self):
        pg = self.pg
        say("Restoring settings and removing test indexes")
        try:
            pg.query("ALTER SYSTEM RESET max_parallel_workers_per_gather")
            pg.query("ALTER SYSTEM RESET jit")
            pg.query("ALTER SYSTEM RESET enable_autoindex")
            pg.query("SELECT pg_reload_conf()")
            pg.drop_test_indexes()
            if self.a.drop_tables:
                pg.query("DROP TABLE IF EXISTS ai_orders, ai_small, ai_writes")
        except Exception as e:
            self.errors.append("cleanup: %s" % e)
        lines = [l for l in pg.log_since(self.log_start) if "autoindex" in l]
        with open(os.path.join(self.out, "server_log_autoindex.txt"), "w") as f:
            f.write("\n".join(lines) + "\n")

    # ------------------------------------------------------------- S1
    def s1_speedup(self):
        pg, a = self.pg, self.a
        cases = [("customer_id", "customer_id = ?  (about 10 rows)", "lookup_customer.sql",
                  {"customers": max(self.rows // 10, 1)}),
                 ("email", "email = ?  (1 row)", "lookup_email.sql", {"rows": self.rows})]
        runs, timelines = [], []
        for col, label, script, var in cases:
            for rep in range(1, self.d["repeat"] + 1):
                say("S1 %s, run %d/%d: autoindex OFF for %d s" % (col, rep, self.d["repeat"], self.d["off"]))
                self.reset(False)
                path = os.path.join(WORK_DIR, script)
                s_off, tl_off = run_pgbench(pg, a, path, self.d["off"], self.raw, "s1_%s_r%d_off" % (col, rep), var)

                say("S1 %s, run %d: autoindex ON for %d s" % (col, rep, self.d["on"]))
                log_off = pg.log_offset()
                pg.set_autoindex(True)
                t0 = time.time()
                w = IndexWatcher(pg, t0)
                w.start()
                s_on, tl_on = run_pgbench(pg, a, path, self.d["on"], self.raw, "s1_%s_r%d_on" % (col, rep), var, t0=t0)
                w.stop()
                t_idx = w.first("created", "ai_orders", col)
                before = window_stats(tl_on, None, (t_idx - 2) if t_idx is not None else None)
                after = window_stats(tl_on, t_idx + 5) if t_idx is not None else (None, None, 0)
                q_before = scans_until_build(pg.log_since(log_off), "ai_orders", col)

                say("S1 %s, run %d: manual index for %d s" % (col, rep, self.d["manual"]))
                pg.set_autoindex(False)
                pg.drop_test_indexes()
                tb = time.time()
                pg.query("CREATE INDEX ai_manual_%s ON ai_orders (%s)" % (col, col), timeout=3600)
                build_s = time.time() - tb
                s_man, tl_man = run_pgbench(pg, a, path, self.d["manual"], self.raw, "s1_%s_r%d_manual" % (col, rep), var)
                pg.drop_test_indexes()

                off_ms, man_ms, on_ms = s_off["latency_ms"], s_man["latency_ms"], after[0]
                runs.append({"column": col, "label": label, "run": rep,
                             "off_ms": off_ms, "off_tps": s_off["tps"],
                             "on_before_ms": before[0], "on_after_ms": on_ms, "on_after_tps": after[1],
                             "time_to_index_s": t_idx, "scans_until_build": q_before,
                             "manual_ms": man_ms, "manual_tps": s_man["tps"], "manual_build_s": build_s,
                             "speedup": (off_ms / on_ms) if (off_ms and on_ms) else None,
                             "on_vs_manual": (on_ms / man_ms) if (on_ms and man_ms) else None})
                for mode, tl in (("off", tl_off), ("on", tl_on), ("manual", tl_man)):
                    for r in tl:
                        timelines.append([col, rep, mode] + r)
                if rep == 1:
                    self.results.setdefault("s1_charts", []).append((col, label, tl_off, tl_on, tl_man, t_idx))
        keys = ["column", "label", "run", "off_ms", "off_tps", "on_before_ms", "on_after_ms", "on_after_tps",
                "time_to_index_s", "scans_until_build", "manual_ms", "manual_tps", "manual_build_s",
                "speedup", "on_vs_manual"]
        write_csv(os.path.join(self.csv, "s1_speedup_runs.csv"),
                  ["column", "query", "run", "off_latency_ms", "off_tps", "on_latency_before_index_ms",
                   "on_latency_after_index_ms", "on_tps_after_index", "time_to_index_s", "seq_scans_until_build",
                   "manual_latency_ms", "manual_tps", "manual_index_build_s", "speedup_off_vs_on", "on_vs_manual_ratio"],
                  [[r[k] for k in keys] for r in runs])
        write_csv(os.path.join(self.csv, "s1_latency_per_second.csv"),
                  ["column", "run", "mode", "second", "transactions", "mean_latency_ms", "min_latency_ms", "max_latency_ms"],
                  timelines)
        summary = []
        for col, label, _, _ in cases:
            rs = [r for r in runs if r["column"] == col]
            summary.append({"column": col, "label": label, "runs": len(rs),
                            **{k: median_or_none([r[k] for r in rs]) for k in keys[3:]}})
        write_csv(os.path.join(self.csv, "s1_speedup_summary.csv"),
                  ["column", "query", "runs", "off_latency_ms", "on_latency_after_index_ms", "manual_latency_ms",
                   "speedup_off_vs_on", "time_to_index_s", "seq_scans_until_build", "manual_index_build_s"],
                  [[s["column"], s["label"], s["runs"], s["off_ms"], s["on_after_ms"], s["manual_ms"], s["speedup"],
                    s["time_to_index_s"], s["scans_until_build"], s["manual_build_s"]] for s in summary])
        self.results["s1"] = summary

    # ------------------------------------------------------------- S2 + S4
    def s2_selectivity_and_s4_unused(self):
        pg = self.pg
        rnd = random.Random(42)
        n_before, n_after = 15, 5
        cases = [
            ("ai_orders", "email", "1 row (unique)", "build", lambda: "email = md5('%d')" % rnd.randint(1, self.rows)),
            ("ai_orders", "customer_id", "about 10 rows", "build",
             lambda: "customer_id = %d" % rnd.randint(1, max(self.rows // 10, 1))),
            ("ai_orders", "region", "1% of rows", "build", lambda: "region = %d" % rnd.randint(0, 99)),
            ("ai_orders", "category", "5% of rows", "build only if cheaper", lambda: "category = %d" % rnd.randint(0, 19)),
            ("ai_orders", "status", "25% of rows", "skip (over 10%)",
             lambda: "status = '%s'" % rnd.choice(["pending", "paid", "shipped", "delivered"])),
            ("ai_small", "region", "1% of a 5,000-row table", "skip (table too small)",
             lambda: "region = %d" % rnd.randint(0, 99)),
        ]
        say("S2 selectivity: %d queries on each of %d filters, autoindex ON" % (n_before, len(cases)))
        self.reset(True)
        off = pg.log_offset()
        t0 = time.time()
        w = IndexWatcher(pg, t0)
        w.start()
        before = {}
        for tb, col, label, exp, gen in cases:
            times = pg.timed_statements(["SELECT count(*) FROM %s WHERE %s;" % (tb, gen()) for _ in range(n_before)])
            before[(tb, col)] = times
            say("  %s.%s: median %s before" % (tb, col, fmt_ms(median_or_none(times))))
        wait = 2 * self.naptime + 5
        say("S2 waiting %.0f s for the worker to build" % wait)
        time.sleep(wait)
        after, last_use = {}, {}
        for tb, col, label, exp, gen in cases:
            after[(tb, col)] = pg.timed_statements(["SELECT count(*) FROM %s WHERE %s;" % (tb, gen()) for _ in range(n_after)])
            last_use[(tb, col)] = time.time() - t0
        log = pg.log_since(off)
        rows = []
        for tb, col, label, exp, gen in cases:
            built = w.first("created", tb, col)
            decision_lines = [l for l in log if '"%s"."%s"' % (tb, col) in l and "autoindex:" in l]
            reason = decision_lines[-1].split("autoindex:", 1)[1].strip() if decision_lines else "(no log line)"
            reason = reason.replace('"%s"."%s"' % (tb, col), "").lstrip(": ").strip()
            b, af = median_or_none(before[(tb, col)]), median_or_none(after[(tb, col)])
            rows.append({"table": tb, "column": col, "label": label, "expected": exp,
                         "built": "yes" if built is not None else "no", "built_at_s": built,
                         "scans": scans_until_build(log, tb, col) if built is not None else None,
                         "before_ms": b, "after_ms": af, "speedup": (b / af) if (b and af and built is not None) else None,
                         "log": reason})
        write_csv(os.path.join(self.csv, "s2_selectivity.csv"),
                  ["table", "column", "filter_matches", "expected", "index_built", "built_after_s", "seq_scans_until_build",
                   "median_before_ms", "median_after_ms", "speedup", "last_autoindex_log_message"],
                  [[r["table"], r["column"], r["label"], r["expected"], r["built"], r["built_at_s"], r["scans"],
                    r["before_ms"], r["after_ms"], r["speedup"], r["log"]] for r in rows])
        self.results["s2"] = rows

        # S4: stop querying and wait until every index we just built is dropped as unused
        built = [(tb, col) for tb, col, *_ in cases if w.first("created", tb, col) is not None]
        limit = self.grace + self.cleanup + self.naptime + 90
        say("S4 unused cleanup: no more queries, waiting up to %.0f s for %d index(es) to be dropped"
            % (limit, len(built)))
        t_stop = time.time()
        while time.time() - t_stop < limit:
            if all(w.first("dropped", tb, col) is not None for tb, col in built):
                break
            time.sleep(2)
        w.stop()
        log = pg.log_since(off)
        s4 = []
        for tb, col in built:
            dropped = w.first("dropped", tb, col)
            created = w.first("created", tb, col)
            reason = next((l.split("autoindex worker:", 1)[1].strip() for l in log
                           if "dropped index" in l and self._attno_match(tb, col, l)), "")
            s4.append({"table": tb, "column": col, "created_s": created, "last_use_s": last_use[(tb, col)],
                       "dropped_s": dropped,
                       "idle_before_drop_s": (dropped - last_use[(tb, col)]) if dropped is not None else None,
                       "age_at_drop_s": (dropped - created) if (dropped is not None and created is not None) else None,
                       "reason": reason})
        write_csv(os.path.join(self.csv, "s4_unused_drop.csv"),
                  ["table", "column", "created_at_s", "last_used_at_s", "dropped_at_s", "idle_time_before_drop_s",
                   "index_age_at_drop_s", "worker_log_line"],
                  [[r["table"], r["column"], r["created_s"], r["last_use_s"], r["dropped_s"], r["idle_before_drop_s"],
                    r["age_at_drop_s"], r["reason"]] for r in s4])
        self.results["s4"] = s4

    def _attno_match(self, table, column, line):
        try:
            relid = self.pg.value("SELECT '%s'::regclass::oid" % table)
            attno = self.pg.value("SELECT attnum FROM pg_attribute WHERE attrelid = '%s'::regclass AND attname = '%s'"
                                  % (table, column))
            return ("autoidx_%s_%s:" % (relid, attno)) in line
        except Exception:
            return False

    # ------------------------------------------------------------- S3
    def reload_writes_table(self):
        self.pg.query("TRUNCATE ai_writes RESTART IDENTITY; "
                      "INSERT INTO ai_writes (email, payload) SELECT md5('w' || g::text), repeat('y', 60) "
                      "FROM generate_series(1, %d) AS g" % self.write_rows, timeout=3600)
        self.pg.query("VACUUM (ANALYZE) ai_writes", timeout=3600)      # VACUUM must run on its own

    def s3_write_heavy(self):
        pg, a = self.pg, self.a
        say("S3 write-heavy: reloading ai_writes, then building an autoindex on ai_writes.email")
        pg.set_autoindex(False)
        self.reload_writes_table()
        self.reset(True)
        off = pg.log_offset()
        rnd = random.Random(7)
        t0 = time.time()
        w = IndexWatcher(pg, t0)
        w.start()
        n_q = 0
        while w.first("created", "ai_writes", "email") is None and time.time() - t0 < 180:
            pg.timed_statements(["SELECT count(*) FROM ai_writes WHERE email = md5('w%d');" % rnd.randint(1, self.write_rows)
                                 for _ in range(3)])
            n_q += 3
            time.sleep(0.5)
        t_idx = w.first("created", "ai_writes", "email")
        if t_idx is None:
            w.stop()
            raise RuntimeError("no autoindex was built on ai_writes.email within 180 s")
        say("S3 index built after %.0f s (%d lookups); now %d s of inserts (100 rows per transaction) "
            "with one indexed lookup every 5 s" % (t_idx, n_q, self.d["writes"]))

        stop_reader = threading.Event()

        def reader():                 # keeps the index "in use", so it is dropped for writes, not for idleness
            while not stop_reader.wait(5):
                try:
                    pg.query("SELECT count(*) FROM ai_writes WHERE email = md5('w%d')" % rnd.randint(1, self.write_rows))
                except Exception:
                    pass

        rt = threading.Thread(target=reader, daemon=True)
        rt.start()
        s, tl = run_pgbench(pg, a, os.path.join(WORK_DIR, "insert_writes.sql"), self.d["writes"], self.raw,
                            "s3_inserts", clients=2, t0=t0)
        stop_reader.set()
        rt.join(timeout=10)
        w.stop()
        t_drop = w.first("dropped", "ai_writes", "email")
        log = pg.log_since(off)
        reason = next((l.split("autoindex worker:", 1)[1].strip() for l in log
                       if "dropped index" in l and self._attno_match("ai_writes", "email", l)), "")
        start = tl[0][0] if tl else t_idx
        with_idx = window_stats(tl, start + 5, (t_drop - 2) if t_drop is not None else None)
        without = window_stats(tl, t_drop + 5) if t_drop is not None else (None, None, 0)
        m_with, stall_with = median_rate(tl, start + 5, (t_drop - 2) if t_drop is not None else None)
        m_without, stall_without = median_rate(tl, t_drop + 5) if t_drop is not None else (None, 0)
        res = {"time_to_index_s": t_idx, "lookups_to_build": n_q, "drop_s": t_drop,
               "age_at_drop_s": (t_drop - t_idx) if t_drop is not None else None,
               "rows_s_with": m_with * 100 if m_with is not None else None,
               "rows_s_without": m_without * 100 if m_without is not None else None,
               "stall_with": stall_with, "stall_without": stall_without,
               "lat_with": with_idx[0], "lat_without": without[0], "reason": reason, "timeline": tl}
        res["gain_pct"] = ((res["rows_s_without"] / res["rows_s_with"] - 1) * 100
                           if res["rows_s_with"] and res["rows_s_without"] else None)
        write_csv(os.path.join(self.csv, "s3_inserts_per_second.csv"),
                  ["second", "transactions", "rows_inserted", "mean_latency_ms", "index_present"],
                  [[r[0], r[1], r[1] * 100, r[2], "yes" if (t_drop is None or r[0] < t_drop) else "no"] for r in tl])
        write_csv(os.path.join(self.csv, "s3_write_heavy_summary.csv"),
                  ["index_built_after_s", "lookups_needed", "index_dropped_at_s", "index_age_at_drop_s",
                   "rows_per_s_with_index", "rows_per_s_after_drop", "insert_speed_gain_pct",
                   "stalled_seconds_with_index", "stalled_seconds_after_drop",
                   "txn_latency_with_index_ms", "txn_latency_after_drop_ms", "worker_log_line"],
                  [[res["time_to_index_s"], n_q, t_drop, res["age_at_drop_s"], res["rows_s_with"],
                    res["rows_s_without"], res["gain_pct"], stall_with, stall_without,
                    res["lat_with"], res["lat_without"], reason]])
        self.results["s3"] = res
        say("S3 reloading ai_writes to its original size (frees the disk space)")
        pg.set_autoindex(False)
        self.reload_writes_table()

    # ------------------------------------------------------------- S5
    def s5_shift(self):
        pg, a = self.pg, self.a
        A, B = self.d["shiftA"], self.d["shiftB"]
        say("S5 workload shift: %d s of customer_id lookups, then %d s of email lookups" % (A, B))
        self.reset(True)
        t0 = time.time()
        w = IndexWatcher(pg, t0)
        w.start()
        _, tlA = run_pgbench(pg, a, os.path.join(WORK_DIR, "lookup_customer.sql"), A, self.raw, "s5_phaseA",
                             {"customers": max(self.rows // 10, 1)}, t0=t0)
        t_shift = time.time() - t0
        _, tlB = run_pgbench(pg, a, os.path.join(WORK_DIR, "lookup_email.sql"), B, self.raw, "s5_phaseB",
                             {"rows": self.rows}, t0=t0)
        time.sleep(2)
        w.stop()
        tl = [["A: customer_id"] + r for r in tlA] + [["B: email"] + r for r in tlB]
        write_csv(os.path.join(self.csv, "s5_latency_per_second.csv"),
                  ["phase", "second", "transactions", "mean_latency_ms", "min_latency_ms", "max_latency_ms"], tl)
        ev = [[round(e[0], 1), e[1], e[2], e[3], e[4]] for e in w.events]
        write_csv(os.path.join(self.csv, "s5_index_events.csv"), ["second", "event", "index", "table", "column"], ev)
        c_cre, c_drop = w.first("created", "ai_orders", "customer_id"), w.first("dropped", "ai_orders", "customer_id")
        e_cre = w.first("created", "ai_orders", "email")
        self.results["s5"] = {"shift_s": t_shift, "cust_created": c_cre, "cust_dropped": c_drop, "email_created": e_cre,
                              "events": w.events, "tlA": tlA, "tlB": tlB,
                              "A_before": window_stats(tlA, None, (c_cre - 2) if c_cre else None)[0],
                              "A_after": window_stats(tlA, (c_cre + 5) if c_cre else None)[0] if c_cre else None,
                              "B_before": window_stats(tlB, None, (e_cre - 2) if e_cre else None)[0],
                              "B_after": window_stats(tlB, (e_cre + 5) if e_cre else None)[0] if e_cre else None}

    # ------------------------------------------------------------- S6
    def s6_overhead(self):
        pg, a = self.pg, self.a
        variants = [("overhead_range.sql", "range filter on small table (rejected silently)"),
                    ("overhead_equal.sql", "equality on small table (checked fully, skipped, writes a LOG line)")]
        self.reset(False)
        rows, summary = [], []
        for script, label in variants:
            tps = {"off": [], "on": []}
            for rnd_ in range(1, self.d["overhead_rounds"] + 1):
                for mode in (("off", "on") if rnd_ % 2 else ("on", "off")):     # alternate order to cancel drift
                    say("S6 %s, round %d: autoindex %s for %d s" % (script, rnd_, mode.upper(), self.d["overhead"]))
                    pg.set_autoindex(mode == "on")
                    s, _ = run_pgbench(pg, a, os.path.join(WORK_DIR, script), self.d["overhead"], self.raw,
                                       "s6_%s_r%d_%s" % (script[:-4], rnd_, mode), clients=min(a.clients, 2))
                    tps[mode].append(s["tps"])
                    rows.append([label, rnd_, mode, s["tps"], s["latency_ms"]])
            off_t, on_t = median_or_none(tps["off"]), median_or_none(tps["on"])
            off_r, on_r = (min(tps["off"]), max(tps["off"])), (min(tps["on"]), max(tps["on"]))
            pct = ((off_t - on_t) / off_t * 100) if (off_t and on_t) else None
            overlap = off_r[0] <= on_r[1] and on_r[0] <= off_r[1]
            if pct is None:
                verdict = "-"
            elif overlap:
                verdict = "no measurable difference (spreads overlap)"
            elif pct > 0:
                verdict = "autoindex on is %.1f%% slower" % pct
            else:
                verdict = "autoindex on is %.1f%% faster (noise: nothing can speed this up)" % -pct
            summary.append({"label": label, "off_tps": off_t, "on_tps": on_t, "off_range": off_r, "on_range": on_r,
                            "overhead_pct": pct, "verdict": verdict})
        pg.set_autoindex(False)
        write_csv(os.path.join(self.csv, "s6_overhead_runs.csv"),
                  ["query", "round", "autoindex", "tps", "latency_ms"], rows)
        write_csv(os.path.join(self.csv, "s6_overhead_summary.csv"),
                  ["query", "median_tps_off", "median_tps_on", "overhead_pct", "tps_off_min", "tps_off_max",
                   "tps_on_min", "tps_on_max", "verdict"],
                  [[s["label"], s["off_tps"], s["on_tps"], s["overhead_pct"], s["off_range"][0], s["off_range"][1],
                    s["on_range"][0], s["on_range"][1], s["verdict"]] for s in summary])
        self.results["s6"] = summary

    # ------------------------------------------------------------- run everything
    def run(self):
        self.check()
        est = self.estimate()
        say("Results folder: %s" % self.out)
        say("Estimated running time: about %d minutes. You can leave it running." % est)
        steps = [("S1", self.s1_speedup), ("S2+S4", self.s2_selectivity_and_s4_unused),
                 ("S3", self.s3_write_heavy), ("S5", self.s5_shift), ("S6", self.s6_overhead)]
        only = set(x.strip().upper() for x in self.a.only.split(",")) if self.a.only else None
        try:
            self.setup()
            for name, fn in steps:
                if only and not (set(name.split("+")) & only):
                    continue
                t = time.time()
                try:
                    fn()
                    say("%s done in %.1f min" % (name, (time.time() - t) / 60))
                except Exception as e:
                    self.errors.append("%s failed: %s\n%s" % (name, e, traceback.format_exc()))
                    say("%s FAILED: %s (continuing with the next scenario)" % (name, e))
        finally:
            self.finish()
            Report(self).write()
        say("All done in %.1f min. Open %s" % ((time.time() - T_START) / 60, os.path.join(self.out, "report.html")))

    def estimate(self):
        d = self.d
        s1 = 2 * d["repeat"] * (d["off"] + d["on"] + d["manual"] + 40)
        s2 = 60 + 2 * self.naptime + self.grace + self.cleanup + 40
        s3 = 60 + d["writes"]
        s5 = d["shiftA"] + d["shiftB"] + 30
        s6 = 2 * d["overhead_rounds"] * 2 * (d["overhead"] + 3) + 20
        setup = 30 + self.rows / 40000.0
        return int((s1 + s2 + s3 + s5 + s6 + setup) / 60) + 1


# =============================================================== report (text + HTML with SVG charts)
COLORS = {"off": "#b42318", "on": "#1f6feb", "manual": "#2e7d32", "grey": "#667085"}


def svg_line_chart(series, events=(), title="", ylabel="", xlabel="seconds", ylog=False, width=920, height=330,
                   shade=None):
    """series: [(name, color, [(x, y), ...])]; events: [(x, label, color)]; shade: (x0, x1, label)"""
    pts = [(x, y) for _, _, s in series for x, y in s if y is not None and (not ylog or y > 0)]
    if not pts:
        return "<p><i>No data for this chart.</i></p>"
    L, R, T, B = 70, 20, 34, 46
    xs = [p[0] for p in pts]
    ys = [p[1] for p in pts]
    x0, x1 = min(0, min(xs)), max(xs) if max(xs) > 0 else 1
    import math
    if ylog:
        y0 = 10 ** math.floor(math.log10(min(ys)))
        y1 = 10 ** math.ceil(math.log10(max(ys)))
        if y1 <= y0:
            y1 = y0 * 10
        fy = lambda y: T + (height - T - B) * (1 - (math.log10(y) - math.log10(y0)) / (math.log10(y1) - math.log10(y0)))
        ticks = [10 ** k for k in range(int(math.log10(y0)), int(math.log10(y1)) + 1)]
    else:
        y0, y1 = 0, max(ys) * 1.1 or 1
        fy = lambda y: T + (height - T - B) * (1 - (y - y0) / (y1 - y0))
        step = 10 ** math.floor(math.log10(y1 / 5)) if y1 > 0 else 1
        for m in (1, 2, 5, 10):
            if y1 / (step * m) <= 6:
                step *= m
                break
        ticks = [step * k for k in range(0, int(y1 / step) + 1)]
    fx = lambda x: L + (width - L - R) * (x - x0) / ((x1 - x0) or 1)
    o = ['<svg viewBox="0 0 %d %d" width="100%%" xmlns="http://www.w3.org/2000/svg" font-family="Helvetica,Arial,sans-serif">'
         % (width, height)]
    o.append('<text x="%d" y="18" font-size="14" font-weight="bold" fill="#1d2939">%s</text>' % (L, html.escape(title)))
    if shade:
        o.append('<rect x="%.1f" y="%d" width="%.1f" height="%d" fill="#f2f4f7"/>'
                 % (fx(shade[0]), T, max(0, fx(shade[1]) - fx(shade[0])), height - T - B))
        o.append('<text x="%.1f" y="%d" font-size="10" fill="#667085">%s</text>' % (fx(shade[0]) + 4, T + 12, html.escape(shade[2])))
    for t in ticks:
        y = fy(t)
        if T - 1 <= y <= height - B + 1:
            lab = ("%g" % t) if t >= 1 or not ylog else ("%g" % t)
            o.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" stroke="#eaecf0"/>' % (L, width - R, y, y))
            o.append('<text x="%d" y="%.1f" font-size="10" text-anchor="end" fill="#667085">%s</text>' % (L - 6, y + 3, lab))
    o.append('<line x1="%d" x2="%d" y1="%d" y2="%d" stroke="#98a2b3"/>' % (L, width - R, height - B, height - B))
    span = (x1 - x0) or 1
    xstep = next(m * 10 ** e for e in range(0, 6) for m in (1, 2, 5) if span / (m * 10 ** e) <= 10)
    xv = math.ceil(x0 / xstep) * xstep
    while xv <= x1:
        o.append('<text x="%.1f" y="%d" font-size="10" text-anchor="middle" fill="#667085">%.0f</text>' % (fx(xv), height - B + 14, xv))
        o.append('<line x1="%.1f" x2="%.1f" y1="%d" y2="%d" stroke="#98a2b3"/>' % (fx(xv), fx(xv), height - B, height - B + 4))
        xv += xstep
    o.append('<text x="%d" y="%d" font-size="11" text-anchor="middle" fill="#475467">%s</text>'
             % ((L + width - R) // 2, height - 10, html.escape(xlabel)))
    o.append('<text x="14" y="%d" font-size="11" fill="#475467" transform="rotate(-90 14 %d)" text-anchor="middle">%s</text>'
             % ((T + height - B) // 2, (T + height - B) // 2, html.escape(ylabel)))
    for i, (x, label, color) in enumerate(events):
        if x is None:
            continue
        X = fx(x)
        o.append('<line x1="%.1f" x2="%.1f" y1="%d" y2="%d" stroke="%s" stroke-dasharray="4 3" stroke-width="1.3"/>'
                 % (X, X, T, height - B, color))
        o.append('<text x="%.1f" y="%d" font-size="10" fill="%s">%s</text>' % (X + 4, T + 24 + 13 * (i % 3), color, html.escape(label)))
    lx = L + 8
    for name, color, s in series:
        seg = [(fx(x), fy(y)) for x, y in s if y is not None and (not ylog or y > 0)]
        if len(seg) > 1:
            o.append('<polyline fill="none" stroke="%s" stroke-width="1.6" points="%s"/>'
                     % (color, " ".join("%.1f,%.1f" % p for p in seg)))
        o.append('<rect x="%d" y="%d" width="12" height="3" fill="%s"/>' % (lx, height - B - 14, color))
        o.append('<text x="%d" y="%d" font-size="10" fill="#344054">%s</text>' % (lx + 16, height - B - 10, html.escape(name)))
        lx += 16 + 7 * len(name) + 18
    o.append("</svg>")
    return "\n".join(o)


def svg_bar_chart(groups, title="", ylabel="", width=920, height=300):
    """groups: [(group_label, [(bar_label, value, color)])] with a log scale."""
    import math
    vals = [v for _, bars in groups for _, v, _ in bars if v]
    if not vals:
        return "<p><i>No data for this chart.</i></p>"
    L, R, T, B = 70, 20, 34, 50
    y0 = 10 ** math.floor(math.log10(min(vals)))
    y1 = 10 ** math.ceil(math.log10(max(vals)))
    if y1 <= y0:
        y1 = y0 * 10
    fy = lambda y: T + (height - T - B) * (1 - (math.log10(y) - math.log10(y0)) / (math.log10(y1) - math.log10(y0)))
    o = ['<svg viewBox="0 0 %d %d" width="100%%" xmlns="http://www.w3.org/2000/svg" font-family="Helvetica,Arial,sans-serif">'
         % (width, height),
         '<text x="%d" y="18" font-size="14" font-weight="bold" fill="#1d2939">%s</text>' % (L, html.escape(title))]
    for k in range(int(math.log10(y0)), int(math.log10(y1)) + 1):
        y = fy(10 ** k)
        o.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" stroke="#eaecf0"/>' % (L, width - R, y, y))
        o.append('<text x="%d" y="%.1f" font-size="10" text-anchor="end" fill="#667085">%g</text>' % (L - 6, y + 3, 10 ** k))
    o.append('<text x="14" y="%d" font-size="11" fill="#475467" transform="rotate(-90 14 %d)" text-anchor="middle">%s</text>'
             % ((T + height - B) // 2, (T + height - B) // 2, html.escape(ylabel)))
    gw = (width - L - R) / max(1, len(groups))
    for gi, (glabel, bars) in enumerate(groups):
        bw = min(70, (gw - 30) / max(1, len(bars)))
        gx = L + gi * gw + (gw - bw * len(bars)) / 2
        for bi, (blabel, v, color) in enumerate(bars):
            if not v:
                continue
            x = gx + bi * bw
            y = fy(v)
            o.append('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="%s" opacity="0.85"/>'
                     % (x + 3, y, bw - 6, height - B - y, color))
            o.append('<text x="%.1f" y="%.1f" font-size="10" text-anchor="middle" fill="#1d2939">%s</text>'
                     % (x + bw / 2, y - 4, html.escape(fmt_ms(v))))
            o.append('<text x="%.1f" y="%d" font-size="10" text-anchor="middle" fill="#475467">%s</text>'
                     % (x + bw / 2, height - B + 13, html.escape(blabel)))
        o.append('<text x="%.1f" y="%d" font-size="11" font-weight="bold" text-anchor="middle" fill="#344054">%s</text>'
                 % (L + gi * gw + gw / 2, height - B + 30, html.escape(glabel)))
    o.append("</svg>")
    return "\n".join(o)


class Report:
    def __init__(self, bench):
        self.b = bench
        self.r = bench.results

    def write(self):
        text, parts = self.build()
        with open(os.path.join(self.b.out, "summary.txt"), "w") as f:
            f.write(text)
        with open(os.path.join(self.b.out, "report.html"), "w") as f:
            f.write(self.html(parts))
        for i, (name, svg) in enumerate(self.charts):
            with open(os.path.join(self.b.charts, "%02d_%s.svg" % (i + 1, name)), "w") as f:
                f.write(svg)
        if self.b.errors:
            with open(os.path.join(self.b.out, "errors.txt"), "w") as f:
                f.write("\n\n".join(self.b.errors))
        print("\n" + text)

    def build(self):
        b, r = self.b, self.r
        self.charts = []
        T = ["AUTOINDEX BENCHMARK REPORT", "=" * 26, ""]
        parts = []   # (title, intro, table_headers, table_rows, [svg...], note)
        T.append("Run: %s   Mode: %s   Results: %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M"),
                                                       "quick" if b.a.quick else "full", b.out))
        T.append("")

        if "s1" in r:
            hdr = ["Query", "Off (no index)", "Autoindex (after build)", "Manual index", "Speedup",
                   "Time to index", "Seq scans until build", "Manual build time"]
            rows = [[s["label"], fmt_ms(s["off_ms"]), fmt_ms(s["on_after_ms"]), fmt_ms(s["manual_ms"]),
                     fmt_x(s["speedup"]), fmt_s(s["time_to_index_s"]),
                     "-" if s["scans_until_build"] is None else "%d" % s["scans_until_build"],
                     "-" if s["manual_build_s"] is None else "%.1f s" % s["manual_build_s"]] for s in r["s1"]]
            intro = ("Same pgbench workload (%d clients) three ways: autoindex off, autoindex on (it builds the "
                     "index by itself), and a hand-made index. Mean latency per query; median of %d run(s)."
                     % (b.a.clients, b.d["repeat"]))
            svgs = []
            bars = [(s["label"], [("off", s["off_ms"], COLORS["off"]), ("autoindex", s["on_after_ms"], COLORS["on"]),
                                  ("manual", s["manual_ms"], COLORS["manual"])]) for s in r["s1"]]
            svgs.append(("s1_latency_bars", svg_bar_chart(bars, "Mean latency per query (log scale)", "ms")))
            for col, label, tl_off, tl_on, tl_man, t_idx in r.get("s1_charts", []):
                ser = [("off", COLORS["off"], [(x[0] - tl_off[0][0], x[2]) for x in tl_off] if tl_off else []),
                       ("autoindex on", COLORS["on"], [(x[0], x[2]) for x in tl_on]),
                       ("manual index", COLORS["manual"], [(x[0] - tl_man[0][0], x[2]) for x in tl_man] if tl_man else [])]
                svgs.append(("s1_timeline_" + col, svg_line_chart(
                    ser, [(t_idx, "index created (%s)" % fmt_s(t_idx), COLORS["on"])],
                    "Latency per second: %s" % label, "mean latency (ms, log scale)", ylog=True)))
            parts.append(("S1. Speedup on repeated lookups", intro, hdr, rows, svgs,
                          "Speedup = off latency / autoindex latency once the index exists. Time to index is "
                          "measured once per second (about 1 s precision). Seq scans until build = the scan at which "
                          "the summed savings first reached the build cost (from the server log)."))
            T += ["S1. SPEEDUP ON REPEATED LOOKUPS", intro, "", text_table(hdr, rows), ""]

        if "s2" in r:
            hdr = ["Filter", "Matches", "Expected", "Index built?", "Built after", "Scans until build", "Before",
                   "After", "Speedup", "Autoindex's last log message"]
            rows = [["%s.%s" % (x["table"], x["column"]), x["label"], x["expected"], x["built"], fmt_s(x["built_at_s"]),
                     "-" if x["scans"] is None else x["scans"],
                     fmt_ms(x["before_ms"]), fmt_ms(x["after_ms"]), fmt_x(x["speedup"]), x["log"]]
                    for x in r["s2"]]
            intro = ("15 queries on each filter with autoindex on, a wait of two worker rounds, then 5 more. "
                     "Shows that the cost model builds only useful indexes. Times are medians.")
            parts.append(("S2. Which filters get an index", intro, hdr, rows, [], ""))
            T += ["S2. WHICH FILTERS GET AN INDEX", intro, "", text_table(hdr, rows), ""]

        if "s4" in r:
            hdr = ["Index on", "Idle time before drop", "Index age at drop", "Worker's message"]
            rows = [["%s.%s" % (x["table"], x["column"]), fmt_s(x["idle_before_drop_s"]), fmt_s(x["age_at_drop_s"]),
                     x["reason"][:100]] for x in r["s4"]]
            intro = ("After S2 no more queries were run. Rule: drop when unused for %d s (checked every %d s), "
                     "so the expected idle time is %d-%d s." % (b.grace, b.cleanup, b.grace, b.grace + b.cleanup + b.naptime))
            parts.append(("S4. Unused indexes are removed", intro, hdr, rows, [], ""))
            T += ["S4. UNUSED INDEXES ARE REMOVED", intro, "", text_table(hdr, rows), ""]

        if "s3" in r:
            x = r["s3"]
            hdr = ["Measure", "Value"]
            rows = [["Index built after", "%s (%d lookups)" % (fmt_s(x["time_to_index_s"]), x["lookups_to_build"])],
                    ["Index dropped after (age)", fmt_s(x["age_at_drop_s"])],
                    ["Inserted rows/s with the index (median)", "-" if not x["rows_s_with"] else "%.0f" % x["rows_s_with"]],
                    ["Inserted rows/s after the drop (median)", "-" if not x["rows_s_without"] else "%.0f" % x["rows_s_without"]],
                    ["Insert speed gained by dropping", "-" if x["gain_pct"] is None else "%+.1f%%" % x["gain_pct"]],
                    ["Seconds with zero inserts (disk stalls), with / after",
                     "%d / %d (left out of the medians)" % (x["stall_with"], x["stall_without"])],
                    ["Worker's message", x["reason"]]]
            intro = ("An autoindex is built on ai_writes.email, then %d s of inserts (100 rows per transaction, 2 "
                     "clients) with one indexed lookup every 5 s. Rule: drop when writes exceed %d per index use, "
                     "after a %d s grace period. Rows/s are medians over the seconds that had inserts; seconds where the disk "
                     "stalled (zero inserts, e.g. during a checkpoint) are counted separately."
                     % (b.d["writes"], b.h["AUTOINDEX_MAX_WRITES_PER_USE"], b.grace))
            tl = x["timeline"]
            svg = svg_line_chart([("rows inserted per second", COLORS["on"], [(q[0], q[1] * 100) for q in tl])],
                                 [(x["time_to_index_s"], "index created", COLORS["on"]),
                                  (x["drop_s"], "index dropped (write-heavy)", COLORS["off"])],
                                 "Insert throughput over time", "rows per second")
            parts.append(("S3. Write-heavy table: the index is dropped", intro, hdr, rows, [("s3_inserts", svg)], ""))
            T += ["S3. WRITE-HEAVY TABLE", intro, "", text_table(hdr, rows), ""]

        if "s5" in r:
            x = r["s5"]
            hdr = ["Event", "Time"]
            rows = [["customer_id index created", fmt_s(x["cust_created"])],
                    ["workload switched to email lookups", fmt_s(x["shift_s"])],
                    ["email index created", fmt_s(x["email_created"])],
                    ["customer_id index dropped (unused)", fmt_s(x["cust_dropped"])],
                    ["phase A latency before / after index", "%s / %s" % (fmt_ms(x["A_before"]), fmt_ms(x["A_after"]))],
                    ["phase B latency before / after index", "%s / %s" % (fmt_ms(x["B_before"]), fmt_ms(x["B_after"]))]]
            intro = ("Queries on customer_id first, then only on email. Autoindex should follow the workload: "
                     "build for email, and drop the now unused customer_id index.")
            ser = [("phase A: customer_id lookups", COLORS["manual"], [(q[0], q[2]) for q in x["tlA"]]),
                   ("phase B: email lookups", COLORS["on"], [(q[0], q[2]) for q in x["tlB"]])]
            evs = [(x["cust_created"], "customer_id index created", COLORS["manual"]),
                   (x["shift_s"], "workload switches", COLORS["grey"]),
                   (x["email_created"], "email index created", COLORS["on"]),
                   (x["cust_dropped"], "customer_id index dropped", COLORS["off"])]
            svg = svg_line_chart(ser, evs, "Latency per second while the workload shifts", "mean latency (ms, log scale)",
                                 ylog=True)
            parts.append(("S5. The workload shifts", intro, hdr, rows, [("s5_shift", svg)], ""))
            T += ["S5. THE WORKLOAD SHIFTS", intro, "", text_table(hdr, rows), ""]

        if "s6" in r:
            hdr = ["Query", "TPS off (median)", "TPS on (median)", "Difference", "Spread off", "Spread on", "Verdict"]
            rows = [[x["label"], "-" if not x["off_tps"] else "%.0f" % x["off_tps"],
                     "-" if not x["on_tps"] else "%.0f" % x["on_tps"],
                     "-" if x["overhead_pct"] is None else "%.1f%%" % x["overhead_pct"],
                     "%.0f-%.0f" % x["off_range"], "%.0f-%.0f" % x["on_range"], x["verdict"]] for x in r["s6"]]
            intro = ("Fast queries autoindex can't help, run with autoindex off and on in alternating order "
                     "(%d round(s) of %d s each, 2 clients; median TPS). If the two spreads overlap, the difference is "
                     "noise, not overhead." % (b.d["overhead_rounds"], b.d["overhead"]))
            parts.append(("S6. Overhead on queries it can't help", intro, hdr, rows, [], ""))
            T += ["S6. OVERHEAD", intro, "", text_table(hdr, rows), ""]

        T += ["ENVIRONMENT", text_table(["Item", "Value"], [[k, v] for k, v in getattr(b, "env", [])]), ""]
        if b.errors:
            T += ["ERRORS (details in errors.txt)"] + [e.splitlines()[0] for e in b.errors] + [""]
        T += ["Files: csv/ (all numbers), charts/ (SVG), raw/ (pgbench logs), server_log_autoindex.txt"]
        for p in parts:
            for name, svg in p[4]:
                self.charts.append((name, svg))
        return "\n".join(T) + "\n", parts

    def html(self, parts):
        b = self.b
        css = """body{font-family:-apple-system,Helvetica,Arial,sans-serif;max-width:1000px;margin:32px auto;padding:0 20px;
color:#1d2939;line-height:1.45}h1{font-size:26px;margin-bottom:4px}h2{font-size:19px;margin-top:38px;border-bottom:2px solid #1f6feb;
padding-bottom:4px}p.intro{color:#475467}table{border-collapse:collapse;width:100%;font-size:13px;margin:10px 0 16px}
th{background:#f2f4f7;text-align:left;padding:6px 8px;border-bottom:1px solid #d0d5dd}td{padding:6px 8px;border-bottom:1px solid #eaecf0;
vertical-align:top}.note{font-size:12px;color:#667085}.err{background:#fef3f2;border:1px solid #fda29b;padding:10px;border-radius:6px}
.meta{color:#667085;font-size:13px}svg{margin:8px 0 18px}"""
        o = ["<!DOCTYPE html><html><head><meta charset='utf-8'><title>Autoindex benchmark</title><style>%s</style></head><body>" % css,
             "<h1>Autoindex benchmark</h1>",
             "<p class='meta'>%s &middot; %s mode &middot; %s</p>" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M"),
                                                                   "quick" if b.a.quick else "full", html.escape(b.out))]
        if b.errors:
            o.append("<div class='err'><b>Some scenarios failed</b> (see errors.txt):<br>%s</div>"
                     % "<br>".join(html.escape(e.splitlines()[0]) for e in b.errors))
        for title, intro, hdr, rows, svgs, note in parts:
            o.append("<h2>%s</h2><p class='intro'>%s</p>" % (html.escape(title), html.escape(intro)))
            o.append("<table><tr>%s</tr>%s</table>" % ("".join("<th>%s</th>" % html.escape(h) for h in hdr),
                                                      "".join("<tr>%s</tr>" % "".join("<td>%s</td>" % html.escape(str(c))
                                                                                      for c in row) for row in rows)))
            for _, svg in svgs:
                o.append(svg)
            if note:
                o.append("<p class='note'>%s</p>" % html.escape(note))
        o.append("<h2>Environment</h2><table>%s</table>" % "".join(
            "<tr><td>%s</td><td>%s</td></tr>" % (html.escape(str(k)), html.escape(str(v))) for k, v in getattr(b, "env", [])))
        o.append("<p class='note'>Raw numbers: csv/ folder. pgbench logs: raw/. Autoindex log lines: server_log_autoindex.txt.</p>")
        o.append("</body></html>")
        return "\n".join(o)


# =============================================================== main
def main():
    p = argparse.ArgumentParser(description="Benchmark the autoindex PostgreSQL build.")
    p.add_argument("--pgdata", default=os.environ.get("PGDATA"), help="data directory (default: $PGDATA)")
    p.add_argument("--bindir", default=None, help="folder with psql/pgbench/pg_ctl (default: from PATH)")
    p.add_argument("--port", type=int, default=int(os.environ.get("PGPORT", "9432")), help="default: $PGPORT or 9432")
    p.add_argument("--host", default=os.environ.get("PGHOST"), help="default: local socket")
    p.add_argument("--user", default=None, help="database user (default: your login name)")
    p.add_argument("--dbname", default="dev", help="must be the database the worker manages (default: dev)")
    p.add_argument("--scale", type=float, default=5.0, help="main table size in millions of rows (default 5)")
    p.add_argument("--repeat", type=int, default=3, help="runs per S1 case; the median is reported (default 3)")
    p.add_argument("--clients", type=int, default=4, help="pgbench clients (default 4)")
    p.add_argument("--threads", type=int, default=2, help="pgbench threads (default 2)")
    p.add_argument("--quick", action="store_true", help="1M rows, short runs, no repeats (about 20 min)")
    p.add_argument("--only", default="", help="run only some scenarios, e.g. S1,S3")
    p.add_argument("--skip-setup", action="store_true", help="reuse existing test tables if their size matches")
    p.add_argument("--drop-tables", action="store_true", help="drop the test tables at the end")
    p.add_argument("--header", default=os.path.join(HERE, "..", "src", "include", "executor", "autoindex.h"),
                   help="path to autoindex.h, to read the timing settings")
    p.add_argument("--results", default=os.path.join(HERE, "results"), help="where result folders go")
    a = p.parse_args()
    if a.quick and a.scale == 5.0:
        a.scale = 1.0
    if not a.pgdata:
        sys.exit("Set PGDATA or pass --pgdata (the script restarts the server between scenarios).")
    a.pgdata = os.path.expanduser(a.pgdata)
    if a.bindir is None:
        found = shutil.which("pg_ctl")
        a.bindir = os.path.dirname(found) if found else None
    Bench(a).run()


if __name__ == "__main__":
    main()