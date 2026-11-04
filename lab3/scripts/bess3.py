#!/usr/bin/env python3
"""Lab 3, variant 10 (BESS), sub-variant A: Cassandra schema optimisation for time series.

Runs inside the `client` container (see docker-compose.yml), next to a three-node
Cassandra 4.1 cluster. The host-side orchestrator lab.py calls the commands below
and runs nodetool on the nodes.

Commands:
  schema            create keyspace (RF=3) and the tables of the three schemas
  load              generate 30 days x 8 BESS at 5 s and write them to all three schemas
  mv                create the two materialized views on the hourly schema, wait for the build
  bench             read benchmark: latest 100 / latest hour / 6 h range / daily aggregation
  filters           filtered queries: ALLOW FILTERING versus materialized views
  mvwrite           write-throughput cost of materialized views
  compread LABEL    hourly-schema read latency under the current compression (sub-variant A)
  ttl               TTL demonstration on a short-lived table (sub-variant A)
  plots             charts from results/*.csv
"""
import csv
import datetime as dt
import json
import math
import os
import random
import statistics
import sys
import threading
import time
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
RAW = RESULTS / "raw"
KS = "bess_ts"

START = dt.datetime(2026, 11, 1)
DAYS = int(os.environ.get("BESS_DAYS", 30))
STEP_S = int(os.environ.get("BESS_STEP_S", 5))
STEP_K = STEP_S / 5
STEPS = DAYS * 86400 // STEP_S
FREQ_ALERT_MHZ = 100
LOW_EFF_PCT = 88.0

DEVICES = {
    "BESS_001": (20, 10, True),
    "BESS_002": (40, 20, False),
    "BESS_003": (10, 5, True),
    "BESS_004": (100, 50, False),
    "BESS_005": (60, 30, True),
    "BESS_006": (80, 40, False),
    "BESS_007": (30, 15, True),
    "BESS_008": (50, 25, False),
}
MODES = ["frequency_regulation", "peak_shaving", "arbitrage", "backup"]

COLS = ["device_id", "ts", "soc", "grid_frequency", "freq_dev_mhz", "freq_alert_mhz", "mode", "status",
        "power_kw", "voltage", "current", "temperature", "efficiency", "low_eff_mode"]
COL_DEFS = """
    soc float, grid_frequency double, freq_dev_mhz int, freq_alert_mhz int,
    mode text, status text, power_kw float, voltage float, current float,
    temperature float, efficiency float, low_eff_mode text"""

TABLES = {
    "telemetry_simple": f"""
CREATE TABLE IF NOT EXISTS {KS}.telemetry_simple (
    device_id text, ts timestamp, {COL_DEFS},
    PRIMARY KEY ((device_id), ts)
) WITH CLUSTERING ORDER BY (ts DESC)""",
    "telemetry_hourly": f"""
CREATE TABLE IF NOT EXISTS {KS}.telemetry_hourly (
    device_id text, bucket_hour timestamp, ts timestamp, {COL_DEFS},
    PRIMARY KEY ((device_id, bucket_hour), ts)
) WITH CLUSTERING ORDER BY (ts DESC)""",
    "telemetry_daily": f"""
CREATE TABLE IF NOT EXISTS {KS}.telemetry_daily (
    device_id text, bucket_date date, ts timestamp, {COL_DEFS},
    PRIMARY KEY ((device_id, bucket_date), ts)
) WITH CLUSTERING ORDER BY (ts DESC)""",
    "telemetry_hourly_agg": f"""
CREATE TABLE IF NOT EXISTS {KS}.telemetry_hourly_agg (
    device_id text, bucket_month text, hour timestamp,
    samples int, soc_avg float, soc_min float, soc_max float,
    power_avg_kw float, power_min_kw float, power_max_kw float,
    freq_avg double, freq_min double, freq_max double, freq_dev_max_mhz int, freq_alerts int,
    temp_max float, eff_avg float, low_eff_samples int,
    energy_charged_kwh double, energy_discharged_kwh double, dominant_mode text,
    PRIMARY KEY ((device_id, bucket_month), hour)
) WITH CLUSTERING ORDER BY (hour DESC)""",
    "daily_cycles": f"""
CREATE TABLE IF NOT EXISTS {KS}.daily_cycles (
    device_id text, bucket_date date,
    energy_charged_kwh double, energy_discharged_kwh double, equivalent_cycles double,
    roundtrip_eff double, soc_min float, soc_max float, minutes_by_mode map<text, int>,
    PRIMARY KEY ((device_id), bucket_date)
) WITH CLUSTERING ORDER BY (bucket_date DESC)""",
}

VIEWS = {
    "mv_freq_deviation": f"""
CREATE MATERIALIZED VIEW IF NOT EXISTS {KS}.mv_freq_deviation AS
    SELECT * FROM {KS}.telemetry_hourly
    WHERE bucket_hour IS NOT NULL AND freq_alert_mhz IS NOT NULL
      AND device_id IS NOT NULL AND ts IS NOT NULL
    PRIMARY KEY ((bucket_hour), freq_alert_mhz, device_id, ts)
    WITH CLUSTERING ORDER BY (freq_alert_mhz DESC, device_id ASC, ts DESC)""",
    "mv_low_efficiency_by_mode": f"""
CREATE MATERIALIZED VIEW IF NOT EXISTS {KS}.mv_low_efficiency_by_mode AS
    SELECT * FROM {KS}.telemetry_hourly
    WHERE low_eff_mode IS NOT NULL AND bucket_hour IS NOT NULL
      AND device_id IS NOT NULL AND ts IS NOT NULL
    PRIMARY KEY ((low_eff_mode, bucket_hour), device_id, ts)""",
}

RAW_TABLES = ["telemetry_simple", "telemetry_hourly", "telemetry_daily"]
SCHEMA_NAMES = {"telemetry_simple": "Simple", "telemetry_hourly": "Hourly", "telemetry_daily": "Daily"}
BATCH_ROWS = 50
WRITE_CONCURRENCY = 32

def connect():
    from cassandra import ConsistencyLevel
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy

    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
        consistency_level=ConsistencyLevel.LOCAL_QUORUM,
        request_timeout=300,
    )
    cluster = Cluster(["cass1", "cass2", "cass3"], execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    return cluster, cluster.connect()

def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

def pct(values, q):
    s = sorted(values)
    return s[max(0, min(len(s) - 1, math.ceil(q * len(s)) - 1))]

def summary_ms(seconds):
    ms = [v * 1000 for v in seconds]
    return {"avg": round(statistics.fmean(ms), 2), "p50": round(pct(ms, .50), 2), "p95": round(pct(ms, .95), 2),
            "p99": round(pct(ms, .99), 2), "max": round(max(ms), 2)}

def write_csv(name, rows):
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / name
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    log(f"saved {path.relative_to(ROOT)}")

def append_csv(name, row):
    path = RESULTS / name
    new = not path.exists()
    with path.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new:
            w.writeheader()
        w.writerow(row)

def unset_nulls(values):
    from cassandra.query import UNSET_VALUE
    return tuple(UNSET_VALUE if v is None else v for v in values)

def floor_hour(t):
    return t.replace(minute=0, second=0, microsecond=0)

def floor_day(t):
    return t.replace(hour=0, minute=0, second=0, microsecond=0)

def grid_frequency_deviation(seed=10):
    rnd = random.Random(seed)
    theta, sigma = 0.02 * STEP_K, 0.006 * math.sqrt(STEP_K)
    dev = [0.0] * STEPS
    x = 0.0
    for i in range(STEPS):
        x += -theta * x + rnd.gauss(0, sigma)
        dev[i] = x
    steps_per_day = 86400 // STEP_S
    for day in range(DAYS):
        for _ in range(rnd.choice([2, 3, 3, 4])):
            start = day * steps_per_day + rnd.randrange(steps_per_day)
            depth = rnd.uniform(0.10, 0.19) * (1 if rnd.random() < 0.25 else -1)
            length = round(rnd.randint(6, 30) / STEP_K)
            for k in range(length):
                if start + k < STEPS:
                    dev[start + k] += depth * (1 - k / length)
    return [max(-0.2, min(0.2, v)) for v in dev]

def generate_device(device_id, freq_dev):
    return list(iter_device(device_id, freq_dev))

def iter_device(device_id, freq_dev):
    cap_mwh, p_rated, solar = DEVICES[device_id]
    idx = int(device_id[-3:])
    rnd = random.Random(1000 + idx)
    steps_per_day = 86400 // STEP_S
    backup_day = rnd.randrange(DAYS)
    maint_day = rnd.randrange(DAYS)
    maint_hour = rnd.choice([1, 2, 3, 10, 11])
    soc, temp = 50.0, 22.0
    dt_h = STEP_S / 3600
    for i in range(STEPS):
        ts = START + dt.timedelta(seconds=i * STEP_S)
        day, hour = i // steps_per_day, ts.hour
        df = freq_dev[i] + rnd.gauss(0, 0.002)
        status = None
        if day == maint_day and maint_hour <= hour < maint_hour + 4:
            mode, p, status = "backup", 0.0, "maintenance"
        elif day == backup_day and 12 <= hour < 18:
            mode, p = "backup", 0.0
        elif hour < 6:
            mode, p = "arbitrage", -0.7 * p_rated
        elif 10 <= hour < 15 and solar:
            mode, p = "arbitrage", -0.5 * p_rated
        elif 17 <= hour < 21:
            mode, p = "peak_shaving", 0.85 * p_rated
        else:
            mode = "frequency_regulation"
            p = -df / 0.2 * p_rated + rnd.gauss(0, 0.02 * p_rated)
        if mode in ("arbitrage", "peak_shaving"):
            p *= 1 + rnd.gauss(0, 0.03)
        if p > 0 and soc <= 12 or p < 0 and soc >= 88:
            p = 0.0
        p = max(-p_rated, min(p_rated, p))
        load = abs(p) / p_rated
        target = 20 + 4 * math.sin(2 * math.pi * (hour - 9) / 24) + 12 * load
        temp += (target - temp) * 0.002 * STEP_K
        temp_c = max(15.0, min(35.0, temp + rnd.gauss(0, 0.1)))
        eff = 95 - 7 * load - 0.25 * max(0.0, temp_c - 27) + rnd.gauss(0, 0.4)
        eff = round(max(85.0, min(95.0, eff)), 2)
        one_way = math.sqrt(eff / 100)
        if p > 0:
            soc -= p * dt_h / cap_mwh * 100 / one_way
        else:
            soc += -p * dt_h / cap_mwh * 100 * one_way
        soc = max(10.0, min(90.0, soc))
        if status is None:
            status = "discharging" if p > 0.01 * p_rated else "charging" if p < -0.01 * p_rated else "idle"
        voltage = 820 + 6.5 * soc + (-15 if p > 0 else 15 if p < 0 else 0) + rnd.gauss(0, 2)
        current = max(100.0, min(5000.0, 100 + 4900 * load))
        dev_mhz = round(abs(df) * 1000)
        yield (
            device_id, ts, round(soc, 2), round(50 + df, 4), dev_mhz,
            dev_mhz if dev_mhz >= FREQ_ALERT_MHZ else None, mode, status,
            round(p * 1000, 1), round(voltage, 1), round(current, 1), round(temp_c, 2), eff,
            mode if eff < LOW_EFF_PCT else None,
        )

def aggregates(rows, cap_mwh):
    hourly, daily = defaultdict(list), defaultdict(list)
    for r in rows:
        hourly[floor_hour(r[1])].append(r)
        daily[r[1].date()].append(r)
    e = STEP_S / 3600
    agg_rows = []
    for hour, rs in hourly.items():
        soc = [r[2] for r in rs]; pw = [r[8] for r in rs]; fr = [r[3] for r in rs]
        agg_rows.append((
            rs[0][0], hour.strftime("%Y-%m"), hour, len(rs),
            round(statistics.fmean(soc), 2), min(soc), max(soc),
            round(statistics.fmean(pw), 1), min(pw), max(pw),
            round(statistics.fmean(fr), 4), min(fr), max(fr), max(r[4] for r in rs),
            sum(1 for r in rs if r[5] is not None), max(r[11] for r in rs),
            round(statistics.fmean(r[12] for r in rs), 2), sum(1 for r in rs if r[13] is not None),
            round(sum(-p for p in pw if p < 0) * e, 1), round(sum(p for p in pw if p > 0) * e, 1),
            Counter(r[6] for r in rs).most_common(1)[0][0],
        ))
    cycle_rows = []
    for day, rs in daily.items():
        charged = sum(-r[8] for r in rs if r[8] < 0) * e
        discharged = sum(r[8] for r in rs if r[8] > 0) * e
        minutes = Counter(r[6] for r in rs)
        cycle_rows.append((
            rs[0][0], day, round(charged, 1), round(discharged, 1), round(discharged / (cap_mwh * 1000), 3),
            round(discharged / charged, 3) if charged else None,
            min(r[2] for r in rs), max(r[2] for r in rs),
            {m: c * STEP_S // 60 for m, c in minutes.items()},
        ))
    return agg_rows, cycle_rows

class AsyncWriter:

    def __init__(self, session, concurrency=WRITE_CONCURRENCY):
        self.session = session
        self.concurrency = concurrency
        self.sem = threading.Semaphore(concurrency)
        self.latencies, self.failed = [], []

    def submit(self, stmt, params=None):
        if params is not None:
            params = unset_nulls(params)
        self.sem.acquire()
        t0 = time.perf_counter()
        fut = self.session.execute_async(stmt, params)
        fut.add_callbacks(self._ok, self._err, callback_args=(t0,), errback_args=(stmt, params))

    def _ok(self, _result, t0):
        self.latencies.append(time.perf_counter() - t0)
        self.sem.release()

    def _err(self, exc, stmt, params):
        self.failed.append((stmt, params, repr(exc)))
        self.sem.release()

    def drain(self):
        for _ in range(self.concurrency):
            self.sem.acquire()
        for _ in range(self.concurrency):
            self.sem.release()
        retried = 0
        while self.failed:
            stmt, params, _ = self.failed.pop()
            for attempt in range(5):
                try:
                    self.session.execute(stmt, params)
                    retried += 1
                    break
                except Exception:
                    time.sleep(1 + attempt)
            else:
                raise RuntimeError("write failed after retries")
        return retried

def partition_batches(rows, key_fn, prepared, row_fn):
    from cassandra import ConsistencyLevel
    from cassandra.query import BatchStatement, BatchType

    batch, key, n = None, None, 0
    for r in rows:
        k = key_fn(r)
        if batch is None or k != key or n >= BATCH_ROWS:
            if batch is not None:
                yield batch
            batch = BatchStatement(batch_type=BatchType.UNLOGGED, consistency_level=ConsistencyLevel.LOCAL_QUORUM)
            key, n = k, 0
        batch.add(prepared, unset_nulls(row_fn(r)))
        n += 1
    if batch is not None:
        yield batch

def cmd_schema():
    cluster, s = connect()
    s.execute(f"DROP KEYSPACE IF EXISTS {KS}", timeout=300)
    ks = (f"CREATE KEYSPACE {KS} WITH replication = "
          "{'class': 'NetworkTopologyStrategy', 'dc1': 3}")
    s.execute(ks)
    ddl = [ks + ";"]
    for name, stmt in TABLES.items():
        s.execute(stmt, timeout=120)
        ddl.append(stmt.strip() + ";")
        log(f"created {KS}.{name}")
    RAW.mkdir(parents=True, exist_ok=True)
    (RAW / "schema_ddl.cql").write_text("\n\n".join(ddl) + "\n\n" +
                                        "\n\n".join(v.strip() + ";" for v in VIEWS.values()) + "\n")
    cluster.shutdown()

def cmd_load():
    cluster, s = connect()
    cols = ", ".join(COLS)
    marks = ", ".join("?" * len(COLS))
    ins = {
        "telemetry_simple": s.prepare(f"INSERT INTO {KS}.telemetry_simple ({cols}) VALUES ({marks})"),
        "telemetry_hourly": s.prepare(
            f"INSERT INTO {KS}.telemetry_hourly (bucket_hour, {cols}) VALUES (?, {marks})"),
        "telemetry_daily": s.prepare(
            f"INSERT INTO {KS}.telemetry_daily (bucket_date, {cols}) VALUES (?, {marks})"),
    }
    plan = {
        "telemetry_simple": (lambda r: r[0], lambda r: r),
        "telemetry_hourly": (lambda r: (r[0], floor_hour(r[1])), lambda r: (floor_hour(r[1]),) + r),
        "telemetry_daily": (lambda r: (r[0], r[1].date()), lambda r: (r[1].date(),) + r),
    }
    agg_ins = s.prepare(f"""INSERT INTO {KS}.telemetry_hourly_agg (device_id, bucket_month, hour, samples,
        soc_avg, soc_min, soc_max, power_avg_kw, power_min_kw, power_max_kw, freq_avg, freq_min, freq_max,
        freq_dev_max_mhz, freq_alerts, temp_max, eff_avg, low_eff_samples, energy_charged_kwh,
        energy_discharged_kwh, dominant_mode) VALUES ({", ".join("?" * 21)})""")
    cyc_ins = s.prepare(f"""INSERT INTO {KS}.daily_cycles (device_id, bucket_date, energy_charged_kwh,
        energy_discharged_kwh, equivalent_cycles, roundtrip_eff, soc_min, soc_max, minutes_by_mode)
        VALUES ({", ".join("?" * 9)})""")

    log("generating shared grid frequency")
    freq = grid_frequency_deviation()
    stats = {t: {"rows": 0, "seconds": 0.0, "batches": [], "retried": 0} for t in RAW_TABLES}
    agg_stats = {"rows": 0, "seconds": 0.0, "lat": []}
    gen_seconds, samples, mode_counts = 0.0, [], Counter()
    alerts = low_eff = 0
    for n, device in enumerate(DEVICES):
        t0 = time.perf_counter()
        rows = generate_device(device, freq)
        gen_seconds += time.perf_counter() - t0
        mode_counts.update(r[6] for r in rows)
        alerts += sum(1 for r in rows if r[5] is not None)
        low_eff += sum(1 for r in rows if r[13] is not None)
        samples.extend(rows[i] for i in (0, 12 * 720 + 7, len(rows) - 1))
        order = RAW_TABLES[n % 3:] + RAW_TABLES[:n % 3]
        for table in order:
            key_fn, row_fn = plan[table]
            w = AsyncWriter(s)
            t0 = time.perf_counter()
            for batch in partition_batches(rows, key_fn, ins[table], row_fn):
                w.submit(batch)
            retried = w.drain()
            took = time.perf_counter() - t0
            st = stats[table]
            st["rows"] += len(rows); st["seconds"] += took; st["batches"].extend(w.latencies)
            st["retried"] += retried
            log(f"{device} -> {table:17s} {len(rows)} rows in {took:6.1f}s = {len(rows) / took:8.0f} rows/s"
                f"{f'  (retried {retried})' if retried else ''}")
        agg_rows, cyc_rows = aggregates(rows, DEVICES[device][0])
        w = AsyncWriter(s, concurrency=64)
        t0 = time.perf_counter()
        for r in agg_rows:
            w.submit(agg_ins, r)
        for r in cyc_rows:
            w.submit(cyc_ins, r)
        w.drain()
        agg_stats["seconds"] += time.perf_counter() - t0
        agg_stats["rows"] += len(agg_rows) + len(cyc_rows)
        agg_stats["lat"].extend(w.latencies)
        del rows

    out = []
    for table in RAW_TABLES:
        st = stats[table]
        lat = summary_ms(st["batches"])
        out.append({"schema": SCHEMA_NAMES[table], "table": table, "rows": st["rows"],
                    "seconds": round(st["seconds"], 1), "rows_per_sec": round(st["rows"] / st["seconds"]),
                    "batch_rows": BATCH_ROWS, "concurrency": WRITE_CONCURRENCY,
                    "batch_lat_avg_ms": lat["avg"], "batch_lat_p50_ms": lat["p50"],
                    "batch_lat_p95_ms": lat["p95"], "batch_lat_p99_ms": lat["p99"],
                    "row_lat_avg_ms": round(lat["avg"] / BATCH_ROWS, 3), "retried_batches": st["retried"]})
    lat = summary_ms(agg_stats["lat"])
    out.append({"schema": "Daily (aggregates)", "table": "telemetry_hourly_agg + daily_cycles",
                "rows": agg_stats["rows"], "seconds": round(agg_stats["seconds"], 1),
                "rows_per_sec": round(agg_stats["rows"] / agg_stats["seconds"]), "batch_rows": 1,
                "concurrency": 64, "batch_lat_avg_ms": lat["avg"], "batch_lat_p50_ms": lat["p50"],
                "batch_lat_p95_ms": lat["p95"], "batch_lat_p99_ms": lat["p99"],
                "row_lat_avg_ms": lat["avg"], "retried_batches": 0})
    write_csv("02_write_throughput.csv", out)
    total = STEPS * len(DEVICES)
    meta = {"devices": len(DEVICES), "days": DAYS, "step_s": STEP_S, "rows_per_device": STEPS,
            "rows_per_schema": total, "generation_seconds": round(gen_seconds, 1),
            "freq_alert_rows": alerts, "freq_alert_share_pct": round(100 * alerts / total, 3),
            "low_eff_rows": low_eff, "low_eff_share_pct": round(100 * low_eff / total, 3),
            "mode_share_pct": {m: round(100 * c / total, 2) for m, c in mode_counts.most_common()}}
    (RESULTS / "01_dataset.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False))
    (RAW / "sample_rows.json").write_text(json.dumps(
        [dict(zip(COLS, (v.isoformat() if isinstance(v, dt.datetime) else v for v in r))) for r in samples[:6]],
        indent=2, ensure_ascii=False))
    log(f"dataset: {json.dumps(meta, ensure_ascii=False)}")
    cluster.shutdown()

def cmd_mv():
    cluster, s = connect()
    for name, stmt in VIEWS.items():
        t0 = time.perf_counter()
        s.execute(stmt, timeout=300)
        log(f"created {name} in {time.perf_counter() - t0:.1f}s (build continues in background)")
    cluster.shutdown()

def anchors(n, seed):
    rnd = random.Random(seed)
    lo, hi = 2 * 86400 // STEP_S, STEPS - 1
    return [(rnd.choice(list(DEVICES)), START + dt.timedelta(seconds=rnd.randint(lo, hi) * STEP_S))
            for _ in range(n)]

def buckets(start, end, step):
    out, b = [], step(start + dt.timedelta(seconds=STEP_S))
    while b <= end:
        out.append(b)
        b = b + (dt.timedelta(hours=1) if step is floor_hour else dt.timedelta(days=1))
    return out

def run_all(s, calls):
    futs = [s.execute_async(st, p) for st, p in calls]
    return sum(sum(1 for _ in f.result()) for f in futs)

class Reader:
    def __init__(self, s):
        self.s = s
        p = s.prepare
        self.q = {
            "simple_latest100": p(f"SELECT * FROM {KS}.telemetry_simple WHERE device_id=? AND ts<=? LIMIT 100"),
            "simple_range": p(f"SELECT * FROM {KS}.telemetry_simple WHERE device_id=? AND ts>? AND ts<=?"),
            "simple_agg": p(f"SELECT count(*), avg(soc), min(soc), max(soc), min(grid_frequency), "
                            f"max(grid_frequency), max(power_kw), min(power_kw) FROM {KS}.telemetry_simple "
                            f"WHERE device_id=? AND ts>=? AND ts<?"),
            "hourly_latest": p(f"SELECT * FROM {KS}.telemetry_hourly WHERE device_id=? AND bucket_hour=? "
                               f"AND ts<=? LIMIT ?"),
            "hourly_range": p(f"SELECT * FROM {KS}.telemetry_hourly WHERE device_id=? AND bucket_hour=? "
                              f"AND ts>? AND ts<=?"),
            "hourly_agg": p(f"SELECT count(*), avg(soc), min(soc), max(soc), min(grid_frequency), "
                            f"max(grid_frequency), max(power_kw), min(power_kw) FROM {KS}.telemetry_hourly "
                            f"WHERE device_id=? AND bucket_hour=?"),
            "daily_latest": p(f"SELECT * FROM {KS}.telemetry_daily WHERE device_id=? AND bucket_date=? "
                              f"AND ts<=? LIMIT ?"),
            "daily_range": p(f"SELECT * FROM {KS}.telemetry_daily WHERE device_id=? AND bucket_date=? "
                             f"AND ts>? AND ts<=?"),
            "daily_agg": p(f"SELECT count(*), avg(soc), min(soc), max(soc), min(grid_frequency), "
                           f"max(grid_frequency), max(power_kw), min(power_kw) FROM {KS}.telemetry_daily "
                           f"WHERE device_id=? AND bucket_date=?"),
            "agg_day": p(f"SELECT * FROM {KS}.telemetry_hourly_agg WHERE device_id=? AND bucket_month=? "
                         f"AND hour>=? AND hour<?"),
            "cycles_day": p(f"SELECT * FROM {KS}.daily_cycles WHERE device_id=? AND bucket_date=?"),
        }

    def latest100(self, schema, dev, t):
        q = self.q
        if schema == "Simple":
            return run_all(self.s, [(q["simple_latest100"], (dev, t))])
        name, bucket, back = (("hourly_latest", floor_hour(t), dt.timedelta(hours=1)) if schema == "Hourly"
                              else ("daily_latest", t.date(), dt.timedelta(days=1)))
        got = 0
        while got < 100:
            got += run_all(self.s, [(q[name], (dev, bucket, t, 100 - got))])
            bucket = bucket - back
        return got

    def time_range(self, schema, dev, t, seconds):
        q, start = self.q, t - dt.timedelta(seconds=seconds)
        if schema == "Simple":
            return run_all(self.s, [(q["simple_range"], (dev, start, t))])
        if schema == "Hourly":
            return run_all(self.s, [(q["hourly_range"], (dev, b, start, t)) for b in buckets(start, t, floor_hour)])
        return run_all(self.s, [(q["daily_range"], (dev, b.date(), start, t)) for b in buckets(start, t, floor_day)])

    def day_agg(self, schema, dev, t):
        q = self.q
        day = floor_day(t) - dt.timedelta(days=1)
        if schema == "Simple":
            return run_all(self.s, [(q["simple_agg"], (dev, day, day + dt.timedelta(days=1)))])
        if schema == "Hourly":
            return run_all(self.s, [(q["hourly_agg"], (dev, day + dt.timedelta(hours=h))) for h in range(24)])
        if schema == "Daily":
            return run_all(self.s, [(q["daily_agg"], (dev, day.date()))])
        return run_all(self.s, [(q["agg_day"], (dev, day.strftime("%Y-%m"), day, day + dt.timedelta(days=1))),
                                (q["cycles_day"], (dev, day.date()))])

QUERIES = [
    ("Q0 Latest 100", lambda r, sc, d, t: r.latest100(sc, d, t)),
    ("Q1 Latest hour", lambda r, sc, d, t: r.time_range(sc, d, t, 3600)),
    ("Q2 6 hour range", lambda r, sc, d, t: r.time_range(sc, d, t, 6 * 3600)),
    ("Q3 Daily aggregation", lambda r, sc, d, t: r.day_agg(sc, d, t)),
]

def measure(fn, points, warmup=10):
    for dev, t in points[:warmup]:
        fn(dev, t)
    lat, rows = [], []
    for dev, t in points:
        t0 = time.perf_counter()
        rows.append(fn(dev, t))
        lat.append(time.perf_counter() - t0)
    return lat, rows

def cmd_bench(iterations=100):
    cluster, s = connect()
    r = Reader(s)
    points = anchors(iterations, seed=33)
    out, raw = [], {}
    for qname, fn in QUERIES:
        schemas = ["Simple", "Hourly", "Daily"] + (["Daily+agg"] if qname.startswith("Q3") else [])
        for sc in schemas:
            lat, rows = measure(lambda d, t: fn(r, sc, d, t), points)
            sm = summary_ms(lat)
            partitions = {"Simple": 1, "Hourly": {"Q0": "1-2", "Q1": "1-2", "Q2": "6-7", "Q3": 24}[qname[:2]],
                          "Daily": {"Q0": "1-2", "Q1": "1-2", "Q2": "1-2", "Q3": 1}[qname[:2]],
                          "Daily+agg": 2}[sc]
            out.append({"query": qname, "schema": sc, "iterations": iterations, "partitions_read": partitions,
                        "rows_avg": round(statistics.fmean(rows)), **{f"{k}_ms": v for k, v in sm.items()}})
            raw[f"{qname}|{sc}"] = [round(v * 1000, 3) for v in lat]
            log(f"{qname:22s} {sc:10s} avg={sm['avg']:7.2f} p50={sm['p50']:7.2f} p95={sm['p95']:7.2f} "
                f"p99={sm['p99']:7.2f} ms rows={statistics.fmean(rows):.0f}")
    write_csv("03_read_latency.csv", out)
    (RAW / "read_latencies_ms.json").write_text(json.dumps(raw))
    cluster.shutdown()

def cmd_filters(iterations=50):
    cluster, s = connect()
    p = s.prepare
    q = {
        "f1_hourly": p(f"SELECT device_id, ts, grid_frequency FROM {KS}.telemetry_hourly "
                       f"WHERE device_id=? AND bucket_hour=? AND freq_dev_mhz>={FREQ_ALERT_MHZ} ALLOW FILTERING"),
        "f1_simple": p(f"SELECT device_id, ts, grid_frequency FROM {KS}.telemetry_simple WHERE device_id=? "
                       f"AND ts>=? AND ts<? AND freq_dev_mhz>={FREQ_ALERT_MHZ} ALLOW FILTERING"),
        "f1_daily": p(f"SELECT device_id, ts, grid_frequency FROM {KS}.telemetry_daily WHERE device_id=? "
                      f"AND bucket_date=? AND freq_dev_mhz>={FREQ_ALERT_MHZ} ALLOW FILTERING"),
        "f1_mv": p(f"SELECT device_id, ts, grid_frequency FROM {KS}.mv_freq_deviation "
                   f"WHERE bucket_hour=? AND freq_alert_mhz>={FREQ_ALERT_MHZ}"),
        "f1_scan": p(f"SELECT device_id, ts, grid_frequency FROM {KS}.telemetry_hourly "
                     f"WHERE ts>=? AND ts<? AND freq_dev_mhz>={FREQ_ALERT_MHZ} ALLOW FILTERING"),
        "f2_hourly": p(f"SELECT device_id, ts, efficiency FROM {KS}.telemetry_hourly WHERE device_id=? "
                       f"AND bucket_hour=? AND mode=? AND efficiency<{LOW_EFF_PCT} ALLOW FILTERING"),
        "f2_simple": p(f"SELECT device_id, ts, efficiency FROM {KS}.telemetry_simple WHERE device_id=? "
                       f"AND ts>=? AND ts<? AND mode=? AND efficiency<{LOW_EFF_PCT} ALLOW FILTERING"),
        "f2_daily": p(f"SELECT device_id, ts, efficiency FROM {KS}.telemetry_daily WHERE device_id=? "
                      f"AND bucket_date=? AND mode=? AND efficiency<{LOW_EFF_PCT} ALLOW FILTERING"),
        "f2_mv": p(f"SELECT device_id, ts, efficiency FROM {KS}.mv_low_efficiency_by_mode "
                   f"WHERE low_eff_mode=? AND bucket_hour=?"),
    }
    devs = list(DEVICES)
    hours = lambda day: [day + dt.timedelta(hours=h) for h in range(24)]
    nextd = lambda day: day + dt.timedelta(days=1)
    mode = "peak_shaving"
    variants = [
        ("F1 Відхилення частоти (флот, доба)", "Hourly + ALLOW FILTERING (192 партиції)",
         lambda day: [(q["f1_hourly"], (d, h)) for d in devs for h in hours(day)]),
        ("F1 Відхилення частоти (флот, доба)", "Simple + ALLOW FILTERING (8 партицій)",
         lambda day: [(q["f1_simple"], (d, day, nextd(day))) for d in devs]),
        ("F1 Відхилення частоти (флот, доба)", "Daily + ALLOW FILTERING (8 партицій)",
         lambda day: [(q["f1_daily"], (d, day.date())) for d in devs]),
        ("F1 Відхилення частоти (флот, доба)", "MV mv_freq_deviation (24 партиції)",
         lambda day: [(q["f1_mv"], (h,)) for h in hours(day)]),
        ("F2 Низька ефективність peak_shaving (флот, доба)", "Hourly + ALLOW FILTERING (192 партиції)",
         lambda day: [(q["f2_hourly"], (d, h, mode)) for d in devs for h in hours(day)]),
        ("F2 Низька ефективність peak_shaving (флот, доба)", "Simple + ALLOW FILTERING (8 партицій)",
         lambda day: [(q["f2_simple"], (d, day, nextd(day), mode)) for d in devs]),
        ("F2 Низька ефективність peak_shaving (флот, доба)", "Daily + ALLOW FILTERING (8 партицій)",
         lambda day: [(q["f2_daily"], (d, day.date(), mode)) for d in devs]),
        ("F2 Низька ефективність peak_shaving (флот, доба)", "MV mv_low_efficiency_by_mode (24 партиції)",
         lambda day: [(q["f2_mv"], (mode, h)) for h in hours(day)]),
    ]
    rnd = random.Random(44)
    days = [START + dt.timedelta(days=rnd.randrange(DAYS)) for _ in range(iterations)]
    out, raw = [], {}
    for filt, method, build in variants:
        for day in days[:5]:
            run_all(s, build(day))
        lat, rows = [], []
        for day in days:
            t0 = time.perf_counter()
            rows.append(run_all(s, build(day)))
            lat.append(time.perf_counter() - t0)
        sm = summary_ms(lat)
        out.append({"filter": filt, "method": method, "iterations": iterations,
                    "rows_avg": round(statistics.fmean(rows), 1), "rows_total": sum(rows),
                    **{f"{k}_ms": v for k, v in sm.items()}})
        raw[f"{filt}|{method}"] = [round(v * 1000, 3) for v in lat]
        log(f"{filt[:3]} {method:45s} avg={sm['avg']:8.2f} p95={sm['p95']:8.2f} ms rows/day={statistics.fmean(rows):.1f}")
    lat, rows, errors = [], [], []
    for day in days[:3]:
        t0 = time.perf_counter()
        try:
            rows.append(run_all(s, [(q["f1_scan"], (day, nextd(day)))]))
            lat.append(time.perf_counter() - t0)
        except Exception as exc:
            errors.append(f"{type(exc).__name__} after {time.perf_counter() - t0:.1f}s")
    row = {"filter": "F1 Відхилення частоти (флот, доба)", "method": "Hourly, без partition key (full scan)",
           "iterations": 3, "rows_avg": round(statistics.fmean(rows), 1) if rows else "",
           "rows_total": sum(rows)}
    if lat:
        row.update({f"{k}_ms": v for k, v in summary_ms(lat).items()})
    else:
        row.update({k: "" for k in ("avg_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms")})
    out.append(row)
    log(f"F1 full scan: ok={len(lat)} avg={row['avg_ms']} ms errors={errors}")
    (RAW / "full_scan_errors.txt").write_text("\n".join(errors) + "\n")
    write_csv("04_mv_filters.csv", out)
    (RAW / "filter_latencies_ms.json").write_text(json.dumps(raw, ensure_ascii=False))
    cluster.shutdown()

def cmd_mvwrite(rounds=2, nrows=150_000):
    cluster, s = connect()
    cols = ", ".join(COLS)
    for t in ("mvw_plain", "mvw_views"):
        s.execute(f"DROP TABLE IF EXISTS {KS}.{t}", timeout=300)
    s.execute(f"DROP MATERIALIZED VIEW IF EXISTS {KS}.mvw_v1", timeout=300)
    s.execute(f"DROP MATERIALIZED VIEW IF EXISTS {KS}.mvw_v2", timeout=300)
    for t in ("mvw_plain", "mvw_views"):
        s.execute(TABLES["telemetry_hourly"].replace("telemetry_hourly", t), timeout=300)
    s.execute(VIEWS["mv_freq_deviation"].replace("mv_freq_deviation", "mvw_v1")
              .replace("telemetry_hourly", "mvw_views"), timeout=300)
    s.execute(VIEWS["mv_low_efficiency_by_mode"].replace("mv_low_efficiency_by_mode", "mvw_v2")
              .replace("telemetry_hourly", "mvw_views"), timeout=300)
    time.sleep(5)
    rows = generate_device("BESS_004", grid_frequency_deviation())[:nrows]
    res = defaultdict(list)
    for rnd_i in range(rounds):
        for t in ("mvw_plain", "mvw_views") if rnd_i % 2 == 0 else ("mvw_views", "mvw_plain"):
            ins = s.prepare(f"INSERT INTO {KS}.{t} (bucket_hour, {cols}) VALUES (?, {', '.join('?' * len(COLS))})")
            w = AsyncWriter(s)
            t0 = time.perf_counter()
            for b in partition_batches(rows, lambda r: floor_hour(r[1]), ins, lambda r: (floor_hour(r[1]),) + r):
                w.submit(b)
            w.drain()
            took = time.perf_counter() - t0
            res[t].append((len(rows) / took, statistics.fmean(w.latencies) * 1000))
            log(f"{t}: {len(rows) / took:.0f} rows/s, batch avg {statistics.fmean(w.latencies) * 1000:.2f} ms")
    out = []
    base = statistics.fmean(v[0] for v in res["mvw_plain"])
    for t, label in (("mvw_plain", "Без MV"), ("mvw_views", "З 2 MV")):
        tput = statistics.fmean(v[0] for v in res[t])
        out.append({"table": label, "rows": nrows, "rounds": rounds, "rows_per_sec": round(tput),
                    "batch_lat_avg_ms": round(statistics.fmean(v[1] for v in res[t]), 2),
                    "throughput_vs_plain": round(tput / base, 2)})
    write_csv("04b_mv_write_overhead.csv", out)
    for v in ("mvw_v1", "mvw_v2"):
        s.execute(f"DROP MATERIALIZED VIEW IF EXISTS {KS}.{v}", timeout=300)
    for t in ("mvw_plain", "mvw_views"):
        s.execute(f"DROP TABLE IF EXISTS {KS}.{t}", timeout=300)
    cluster.shutdown()

def cmd_compread(label, iterations=100):
    cluster, s = connect()
    r = Reader(s)
    points = anchors(iterations, seed=55)
    for qname, fn in (QUERIES[2], QUERIES[3]):
        lat, _ = measure(lambda d, t: fn(r, "Hourly", d, t), points)
        sm = summary_ms(lat)
        append_csv("05b_compression_read.csv", {"compression": label, "query": qname, "schema": "Hourly",
                                                **{f"{k}_ms": v for k, v in sm.items()}})
        log(f"{label:8s} {qname:22s} avg={sm['avg']:.2f} p95={sm['p95']:.2f} ms")
    cluster.shutdown()

def cmd_ttl():
    cluster, s = connect()
    t = "telemetry_ttl_demo"
    s.execute(f"DROP TABLE IF EXISTS {KS}.{t}", timeout=300)
    s.execute(TABLES["telemetry_hourly"].replace("telemetry_hourly", t) +
              " AND default_time_to_live = 60 AND gc_grace_seconds = 60"
              " AND compaction = {'class': 'TimeWindowCompactionStrategy',"
              " 'compaction_window_unit': 'MINUTES', 'compaction_window_size': 1}", timeout=300)
    cols = ", ".join(COLS)
    rows = generate_device("BESS_001", grid_frequency_deviation())[:720]
    ins = s.prepare(f"INSERT INTO {KS}.{t} (bucket_hour, {cols}) VALUES (?, {', '.join('?' * len(COLS))})")
    ins_short = s.prepare(f"INSERT INTO {KS}.{t} (bucket_hour, {cols}) VALUES (?, {', '.join('?' * len(COLS))}) "
                          f"USING TTL 20")
    for i, r in enumerate(rows):
        s.execute(ins_short if i < 60 else ins, unset_nulls((floor_hour(r[1]),) + r))
    count = s.prepare(f"SELECT count(*) FROM {KS}.{t} WHERE device_id=? AND bucket_hour=?")
    key = ("BESS_001", floor_hour(rows[0][1]))
    ttl_row = s.execute(f"SELECT ts, soc, TTL(soc) AS ttl_s FROM {KS}.{t} WHERE device_id=%s AND bucket_hour=%s "
                        f"LIMIT 1", key).one()
    ttl_short = s.execute(f"SELECT ts, soc, TTL(soc) AS ttl_s FROM {KS}.{t} WHERE device_id=%s AND bucket_hour=%s "
                          f"ORDER BY ts ASC LIMIT 1", key).one()
    out, t0 = [], time.time()
    for wait in (0, 25, 45, 65, 75):
        while time.time() - t0 < wait:
            time.sleep(0.5)
        n = s.execute(count, key).one()[0]
        out.append({"seconds_after_insert": wait, "rows_visible": n})
        log(f"TTL demo t+{wait:>2}s: {n} rows visible")
    write_csv("07_ttl_demo.csv", out)
    (RAW / "ttl_demo.txt").write_text(
        f"default_time_to_live=60 s, перші 60 рядків вставлено з USING TTL 20\n"
        f"TTL(soc) звичайного рядка одразу після вставки: {ttl_row.ttl_s} s\n"
        f"TTL(soc) рядка з USING TTL 20: {ttl_short.ttl_s} s\n" +
        "\n".join(f"t+{r['seconds_after_insert']}s: {r['rows_visible']} рядків" for r in out) + "\n")
    s.execute(f"DROP TABLE IF EXISTS {KS}.{t}", timeout=300)
    cluster.shutdown()

def read_csv(name):
    with (RESULTS / name).open() as f:
        return list(csv.DictReader(f))

def cmd_plots():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    raw = json.loads((RAW / "read_latencies_ms.json").read_text())
    queries = [q for q, _ in QUERIES]
    fig, axes = plt.subplots(1, 4, figsize=(18, 4.8))
    for ax, qn in zip(axes, queries):
        keys = [k for k in raw if k.startswith(qn + "|")]
        ax.boxplot([raw[k] for k in keys], tick_labels=[k.split("|")[1] for k in keys], showfliers=True)
        ax.set_yscale("log")
        ax.set_title(qn)
        ax.set_ylabel("затримка, мс (лог. шкала)")
        ax.grid(axis="y", alpha=.3)
    fig.suptitle("Затримка читання за схемами (100 ітерацій, LOCAL_QUORUM, RF=3)")
    fig.tight_layout()
    fig.savefig(RESULTS / "fig1_read_latency.png", dpi=130)

    w = [r for r in read_csv("02_write_throughput.csv")]
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar([r["schema"] for r in w], [int(r["rows_per_sec"]) for r in w], color="#4C72B0")
    ax.set_ylabel("рядків/с")
    ax.set_title("Пропускна здатність запису (batch по 50 рядків, 32 паралельно)")
    ax.grid(axis="y", alpha=.3)
    fig.tight_layout()
    fig.savefig(RESULTS / "fig2_write_throughput.png", dpi=130)

    if (RESULTS / "05_disk_usage.csv").exists():
        d = read_csv("05_disk_usage.csv")
        fig, ax = plt.subplots(figsize=(9, 4.2))
        names = [r["table"] for r in d]
        ax.bar(names, [int(r["partition_max_bytes"]) for r in d], label="максимум", color="#C44E52")
        ax.bar(names, [int(r["partition_mean_bytes"]) for r in d], label="середнє", color="#4C72B0")
        ax.axhline(100 * 1024 ** 2, ls="--", color="k", lw=1)
        ax.text(0, 100 * 1024 ** 2 * 1.15, "межа 100 МБ", fontsize=8)
        ax.set_yscale("log")
        ax.set_ylabel("розмір партиції, байт (лог. шкала)")
        ax.set_title("Розмір партицій за таблицями (nodetool tablestats)")
        ax.legend()
        plt.setp(ax.get_xticklabels(), rotation=20, ha="right")
        fig.tight_layout()
        fig.savefig(RESULTS / "fig3_partition_size.png", dpi=130)

    f = read_csv("04_mv_filters.csv")
    fig, ax = plt.subplots(figsize=(10, 4.5))
    f = [r for r in f if r["avg_ms"]]
    if (RESULTS / "06_secondary_index.csv").exists():
        f += [{**r, "method": "індекс: " + r["method"]} for r in read_csv("06_secondary_index.csv")]
    ax.barh([f"{r['filter'][:2]} {r['method']}" for r in f], [float(r["avg_ms"]) for r in f], color="#55A868")
    ax.set_xscale("log")
    ax.set_xlabel("середня затримка, мс (лог. шкала)")
    ax.set_title("Запити з фільтром: ALLOW FILTERING, MV і вторинний індекс")
    ax.invert_yaxis()
    fig.tight_layout()
    fig.savefig(RESULTS / "fig4_mv_filters.png", dpi=130)

    if (RESULTS / "05a_compression_disk.csv").exists():
        c = read_csv("05a_compression_disk.csv")
        fig, ax = plt.subplots(figsize=(7, 4))
        ax.bar([r["compression"] for r in c], [float(r["space_used_mb"]) for r in c], color="#8172B2")
        for i, r in enumerate(c):
            ax.text(i, float(r["space_used_mb"]), f"{r['savings_pct']}%", ha="center", va="bottom")
        ax.set_ylabel("МБ на вузол")
        ax.set_title("Розмір telemetry_hourly за алгоритмами стиснення (економія відносно none)")
        fig.tight_layout()
        fig.savefig(RESULTS / "fig5_compression.png", dpi=130)
    log("saved results/fig*.png")

def main():
    RAW.mkdir(parents=True, exist_ok=True)
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    commands = {"schema": cmd_schema, "load": cmd_load, "mv": cmd_mv, "bench": cmd_bench,
                "filters": cmd_filters, "mvwrite": cmd_mvwrite, "ttl": cmd_ttl, "plots": cmd_plots}
    if cmd == "compread":
        cmd_compread(sys.argv[2])
    elif cmd in commands:
        commands[cmd]()
    else:
        sys.exit(__doc__)

if __name__ == "__main__":
    main()
