#!/usr/bin/env python3
import datetime as dt
import itertools
import random
import statistics
import sys
import time

sys.path.insert(0, "/lab/scripts")
from bess3 import (BATCH_ROWS, COL_DEFS, COLS, DEVICES, KS, RAW, START, STEP_S, STEPS,
                   WRITE_CONCURRENCY, AsyncWriter, connect, floor_hour, grid_frequency_deviation, iter_device,
                   log, partition_batches, run_all, summary_ms, write_csv)

TTL_S = 90 * 86400
SIMPLE_DEVICE = "BESS_001"
AGG = ("count(*), avg(soc), min(soc), max(soc), min(grid_frequency), max(grid_frequency), "
       "max(power_kw), min(power_kw)")

def floor_10min(t):
    return t.replace(minute=t.minute // 10 * 10, second=0, microsecond=0)

BUCKETED = {
    "telemetry_second": ("bucket_10min", floor_10min, dt.timedelta(minutes=10)),
    "telemetry_hourly_1hz": ("bucket_hour", floor_hour, dt.timedelta(hours=1)),
}

def create_tables(s):
    ddl = []
    for table in [*BUCKETED, "telemetry_simple_1hz"]:
        bucket = BUCKETED[table][0] if table in BUCKETED else None
        column, key = (f" {bucket} timestamp,", f"(device_id, {bucket})") if bucket else ("", "(device_id)")
        stmt = (f"CREATE TABLE {KS}.{table} (\n    device_id text,{column} ts timestamp,{COL_DEFS},\n"
                f"    PRIMARY KEY ({key}, ts)\n) WITH CLUSTERING ORDER BY (ts DESC)"
                f" AND default_time_to_live = {TTL_S}")
        s.execute(f"DROP TABLE IF EXISTS {KS}.{table}", timeout=300)
        s.execute(stmt, timeout=120)
        ddl.append(stmt + ";")
        log(f"created {KS}.{table}")
    (RAW / "schema_second.cql").write_text("\n\n".join(ddl) + "\n")

def cmd_load():
    cluster, s = connect()
    create_tables(s)
    cols, marks = ", ".join(COLS), ", ".join("?" * len(COLS))
    plan = {}
    for table, (bucket, floor, _) in BUCKETED.items():
        ins = s.prepare(f"INSERT INTO {KS}.{table} ({bucket}, {cols}) VALUES (?, {marks})")
        plan[table] = (ins, lambda r, f=floor: (r[0], f(r[1])), lambda r, f=floor: (f(r[1]),) + r)
    plan["telemetry_simple_1hz"] = (s.prepare(f"INSERT INTO {KS}.telemetry_simple_1hz ({cols}) VALUES ({marks})"),
                                    lambda r: r[0], lambda r: r)
    freq = grid_frequency_deviation()
    stats = {t: {"rows": 0, "seconds": 0.0, "lat": [], "retried": 0} for t in plan}
    turn = 0
    for device in DEVICES:
        t_dev, stream = time.perf_counter(), iter_device(device, freq)
        while chunk := list(itertools.islice(stream, 86400 // STEP_S)):
            order = [t for t in plan if t in BUCKETED or device == SIMPLE_DEVICE]
            shift = turn % len(order)
            turn += 1
            for table in order[shift:] + order[:shift]:
                ins, key_fn, row_fn = plan[table]
                w = AsyncWriter(s)
                t0 = time.perf_counter()
                for batch in partition_batches(chunk, key_fn, ins, row_fn):
                    w.submit(batch)
                retried = w.drain()
                st = stats[table]
                st["seconds"] += time.perf_counter() - t0
                st["rows"] += len(chunk)
                st["lat"].extend(w.latencies)
                st["retried"] += retried
        log(f"{device}: {STEPS} rows per table in {time.perf_counter() - t_dev:.0f}s")
    out = []
    for table, st in stats.items():
        lat = summary_ms(st["lat"])
        out.append({"table": table, "rows": st["rows"], "seconds": round(st["seconds"], 1),
                    "rows_per_sec": round(st["rows"] / st["seconds"]), "batch_rows": BATCH_ROWS,
                    "concurrency": WRITE_CONCURRENCY, **{f"batch_lat_{k}_ms": v for k, v in lat.items()},
                    "retried_batches": st["retried"]})
        log(f"{table:22s} {out[-1]['rows_per_sec']} rows/s")
    write_csv("08a_second_write.csv", out)
    row = s.execute(f"SELECT TTL(soc) AS ttl_s FROM {KS}.telemetry_second WHERE device_id=%s AND bucket_10min=%s "
                    f"LIMIT 1", ("BESS_008", floor_10min(START + dt.timedelta(seconds=(STEPS - 1) * STEP_S)))).one()
    (RAW / "second_ttl.txt").write_text(f"default_time_to_live={TTL_S} s, TTL(soc) after load: {row.ttl_s} s\n")
    cluster.shutdown()

def cmd_bench(iterations=100, warmup=10):
    cluster, s = connect()
    q = {}
    for table, (bucket, _, _) in BUCKETED.items():
        where = f"FROM {KS}.{table} WHERE device_id=? AND {bucket}=?"
        q[table] = (s.prepare(f"SELECT * {where} AND ts>? AND ts<=?"), s.prepare(f"SELECT {AGG} {where}"))

    def starts(table, start, end):
        _, floor, length = BUCKETED[table]
        b, out = floor(start + dt.timedelta(seconds=STEP_S)), []
        while b <= end:
            out.append(b)
            b += length
        return out

    def window(seconds):
        def calls(table, dev, t):
            start = t - dt.timedelta(seconds=seconds)
            return [(q[table][0], (dev, b, start, t)) for b in starts(table, start, t)]
        return calls

    def day(table, dev, t):
        end = t.replace(hour=0, minute=0, second=0)
        first = end - dt.timedelta(days=1)
        last = end - dt.timedelta(seconds=STEP_S)
        return [(q[table][1], (dev, b)) for b in starts(table, first - dt.timedelta(seconds=STEP_S), last)]

    queries = [("Остання хвилина", window(60)), ("Останні 10 хвилин", window(600)),
               ("Остання година", window(3600)), ("Діапазон 6 годин", window(6 * 3600)),
               ("Агрегація за добу", day)]
    rnd = random.Random(66)
    points = [(rnd.choice(list(DEVICES)), START + dt.timedelta(seconds=rnd.randrange(86400, STEPS * STEP_S, STEP_S)))
              for _ in range(iterations + warmup)]
    out = []
    for name, calls in queries:
        lat = {t: [] for t in BUCKETED}
        rows = {t: [] for t in BUCKETED}
        parts = {t: [] for t in BUCKETED}
        for i, (dev, t) in enumerate(points):
            tables = list(BUCKETED)[::1 if i % 2 else -1]
            for table in tables:
                batch = calls(table, dev, t)
                t0 = time.perf_counter()
                n = run_all(s, batch)
                took = time.perf_counter() - t0
                if i >= warmup:
                    lat[table].append(took)
                    rows[table].append(n)
                    parts[table].append(len(batch))
        for table in BUCKETED:
            sm = summary_ms(lat[table])
            lo, hi = min(parts[table]), max(parts[table])
            out.append({"query": name, "table": table, "iterations": iterations,
                        "partitions_read": lo if lo == hi else f"{lo}-{hi}",
                        "rows_avg": round(statistics.fmean(rows[table])), **{f"{k}_ms": v for k, v in sm.items()}})
            log(f"{name:20s} {table:22s} avg={sm['avg']:7.2f} p95={sm['p95']:7.2f} ms")
    write_csv("08c_second_read.csv", out)
    cluster.shutdown()

if __name__ == "__main__":
    if STEP_S != 1:
        sys.exit("run it through `python3 lab.py second` (BESS_STEP_S=1 is required)")
    {"load": cmd_load, "bench": cmd_bench}[sys.argv[1]]()
