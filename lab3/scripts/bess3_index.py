#!/usr/bin/env python3
import datetime as dt
import random
import statistics
import sys
import time

sys.path.insert(0, "/lab/scripts")
from bess3 import (DAYS, DEVICES, KS, LOW_EFF_PCT, START, connect, log, run_all,
                   summary_ms, write_csv)

INDEX = "idx_hourly_low_eff_mode"

def main(iterations=50):
    cluster, s = connect()
    s.execute(f"DROP INDEX IF EXISTS {KS}.{INDEX}", timeout=300)
    t0 = time.time()
    s.execute(f"CREATE INDEX {INDEX} ON {KS}.telemetry_hourly (low_eff_mode)", timeout=600)
    probe = f"SELECT ts FROM {KS}.telemetry_hourly WHERE low_eff_mode='peak_shaving' LIMIT 1"
    while True:
        try:
            s.execute(probe, timeout=60)
            built = [r for r in s.execute("SELECT index_name FROM system.\"IndexInfo\" WHERE table_name=%s",
                                          (KS,))]
            if any(r.index_name == f"telemetry_hourly.{INDEX}" or r.index_name == INDEX for r in built):
                break
        except Exception as exc:
            log(f"index not ready: {type(exc).__name__}")
        if time.time() - t0 > 1800:
            raise RuntimeError("index build did not finish")
        time.sleep(3)
    build_s = round(time.time() - t0)
    log(f"index {INDEX} built in {build_s}s")

    p = s.prepare
    q_part = p(f"SELECT device_id, ts, efficiency FROM {KS}.telemetry_hourly "
               f"WHERE device_id=? AND bucket_hour=? AND low_eff_mode=?")
    q_hour = p(f"SELECT device_id, ts, efficiency FROM {KS}.telemetry_hourly "
               f"WHERE low_eff_mode=? AND bucket_hour=? ALLOW FILTERING")
    devs, mode = list(DEVICES), "peak_shaving"
    hours = lambda day: [day + dt.timedelta(hours=h) for h in range(24)]
    variants = [
        ("2i у межах партиції (192 запити)", lambda day: [(q_part, (d, h, mode)) for d in devs for h in hours(day)]),
        ("2i без partition key (24 запити)", lambda day: [(q_hour, (mode, h)) for h in hours(day)]),
    ]
    rnd = random.Random(44)
    days = [START + dt.timedelta(days=rnd.randrange(DAYS)) for _ in range(iterations)]
    out = []
    for method, build in variants:
        for day in days[:5]:
            run_all(s, build(day))
        lat, rows, errors = [], [], []
        for day in days:
            t1 = time.perf_counter()
            try:
                rows.append(run_all(s, build(day)))
                lat.append(time.perf_counter() - t1)
            except Exception as exc:
                errors.append(f"{type(exc).__name__} after {time.perf_counter() - t1:.1f}s")
        sm = summary_ms(lat) if lat else {k: "" for k in ("avg", "p50", "p95", "p99", "max")}
        out.append({"filter": "F2 Низька ефективність peak_shaving (флот, доба)", "method": method,
                    "iterations": iterations, "ok": len(lat), "timeouts": len(errors),
                    "rows_avg": round(statistics.fmean(rows), 1) if rows else "",
                    **{f"{k}_ms": v for k, v in sm.items()}, "index_build_s": build_s})
        log(f"{method:40s} ok={len(lat)} timeouts={len(errors)} avg={sm['avg']} p95={sm['p95']} ms "
            f"rows/day={statistics.fmean(rows) if rows else 0:.1f} {errors[:3]}")
    write_csv("06_secondary_index.csv", out)
    if "--keep" in sys.argv:
        log(f"index {INDEX} kept (drop it manually)")
    else:
        s.execute(f"DROP INDEX IF EXISTS {KS}.{INDEX}", timeout=300)
    log(f"done {INDEX}; efficiency threshold {LOW_EFF_PCT}%")
    cluster.shutdown()

if __name__ == "__main__":
    main()
