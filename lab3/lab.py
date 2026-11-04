#!/usr/bin/env python3
"""Lab 3, variant 10 (BESS), sub-variant A: orchestrator (runs on the host, Python 3.9+, stdlib only).

Drives scripts/bess3.py inside the `cass-client` container and nodetool on cass1..cass3.

Usage:
  python3 lab.py all            # every stage below, in order (~45-60 min)
  python3 lab.py status         # nodetool status / describecluster
  python3 lab.py schema         # keyspace RF=3 + tables of the three schemas
  python3 lab.py load           # 4.15M rows per schema (30 days x 8 BESS x 5 s)
  python3 lab.py mv             # two materialized views + wait for the build
  python3 lab.py compact        # flush + major compaction on every node (stable sizes)
  python3 lab.py bench          # read latency, 4 queries x 3 schemas x 100 iterations
  python3 lab.py filters        # ALLOW FILTERING vs materialized views
  python3 lab.py mvwrite        # write cost of materialized views
  python3 lab.py disk           # tablestats / tablehistograms / compactionstats per node
  python3 lab.py compression    # sub-variant A: none / LZ4 / ZSTD / Deflate on telemetry_hourly
  python3 lab.py ttl            # sub-variant A: TTL demo + production TTL policy
  python3 lab.py ops            # snapshot (backup) + final describe
  python3 lab.py plots          # charts
  python3 lab.py report         # results/REPORT_TABLES.md

Extra stage, not part of `all` (needs the running cluster, about an hour at 30 days):
  python3 lab.py second         # real 1 Hz stream: 10-minute vs hourly buckets, 250 MB Simple partition
  BESS_SECOND_DAYS=2 python3 lab.py second   # light version, 1.4M rows per table
"""
import csv
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
RAW = RESULTS / "raw"
NODES = ["cass1", "cass2", "cass3"]
KS = "bess_ts"
RAW_TABLES = ["telemetry_simple", "telemetry_hourly", "telemetry_daily"]
ALL_TABLES = RAW_TABLES + ["telemetry_hourly_agg", "daily_cycles", "mv_freq_deviation", "mv_low_efficiency_by_mode"]
STEP_S, DEVICES = 5, 8
ROW_SIZE_NOMINAL = 256

def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

def sh(cmd, check=True, timeout=None):
    res = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    if check and res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {cmd}\n{res.stdout}\n{res.stderr}")
    return res.stdout + res.stderr

def nodetool(node, args, timeout=3600):
    return sh(f"docker exec {node} nodetool {args}", timeout=timeout)

def cql(stmt, node="cass1"):
    return sh(f"docker exec {node} cqlsh -e {json.dumps(stmt)}")

def client(args):
    env = f"-e BESS_DAYS={os.environ['BESS_DAYS']} " if "BESS_DAYS" in os.environ else ""
    proc = subprocess.Popen(f"docker exec {env}cass-client python /lab/scripts/bess3.py {args}", shell=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    out = []
    for line in proc.stdout:
        print(line, end="", flush=True)
        out.append(line)
    if proc.wait() != 0:
        raise RuntimeError(f"bess3.py {args} failed")
    return "".join(out)

def sh_stream(cmd):
    if subprocess.run(cmd, shell=True).returncode != 0:
        raise RuntimeError(f"command failed: {cmd}")

def save_raw(name, text):
    RAW.mkdir(parents=True, exist_ok=True)
    (RAW / name).write_text(text)

def write_csv(name, rows):
    with (RESULTS / name).open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    log(f"saved results/{name}")

def read_csv(name):
    path = RESULTS / name
    if not path.exists():
        return []
    with path.open() as f:
        return list(csv.DictReader(f))

def tablestats(node, table=None):
    target = f"{KS}.{table}" if table else KS
    data = json.loads(nodetool(node, f"tablestats -F json {target}"))
    return data[KS]["tables"]

def flush_compact(tables=""):
    for node in NODES:
        t0 = time.time()
        nodetool(node, f"flush {KS} {tables}")
        nodetool(node, f"compact {KS} {tables}", timeout=7200)
        log(f"{node}: flush + major compaction {tables or '(all tables)'} in {time.time() - t0:.0f}s")

def stage_status():
    out = nodetool("cass1", "status") + "\n" + nodetool("cass1", "describecluster")
    save_raw("nodetool_status.txt", out)
    print(out)

def stage_schema():
    client("schema")
    save_raw("describe_keyspace_initial.cql", cql(f"DESCRIBE KEYSPACE {KS}"))

def stage_load():
    client("load")

def stage_mv():
    t0 = time.time()
    client("mv")
    views = ["mv_freq_deviation", "mv_low_efficiency_by_mode"]
    while True:
        status = {v: sh(f"docker exec cass1 nodetool viewbuildstatus {KS}.{v}", check=False) for v in views}
        if all("has finished building" in s for s in status.values()):
            break
        if time.time() - t0 > 3600:
            raise RuntimeError(f"view build did not finish: {status}")
        time.sleep(5)
    took = time.time() - t0
    save_raw("viewbuildstatus.txt", "\n".join(status.values()) + f"\nbuild time: {took:.0f}s\n")
    write_csv("04c_mv_build.csv", [{"views": " + ".join(views), "build_seconds": round(took)}])
    log(f"views built in {took:.0f}s")

def stage_compact():
    flush_compact()

def stage_bench():
    client("bench")

def stage_filters():
    client("filters")

def stage_mvwrite():
    client("mvwrite")

def stage_disk():
    for node in NODES:
        nodetool(node, f"flush {KS}")
    per_node, rows = {}, []
    for node in NODES:
        per_node[node] = tablestats(node)
        save_raw(f"tablestats_{node}.json", json.dumps(per_node[node], indent=1))
    save_raw("tablestats_cass1.txt", nodetool("cass1", f"tablestats {KS}"))
    hist = []
    for t in ALL_TABLES:
        hist.append(nodetool("cass1", f"tablehistograms {KS} {t}"))
    save_raw("tablehistograms_cass1.txt", "\n".join(hist))
    save_raw("compactionstats.txt", "\n".join(f"== {n}\n" + nodetool(n, "compactionstats") for n in NODES))
    save_raw("status_keyspace.txt", nodetool("cass1", f"status {KS}"))
    ds = json.loads((RESULTS / "01_dataset.json").read_text())
    rows_per_schema = ds["rows_per_schema"]
    theory_rows = {"telemetry_simple": ds["days"] * 86400 // STEP_S, "telemetry_hourly": 3600 // STEP_S,
                   "telemetry_daily": 86400 // STEP_S, "telemetry_hourly_agg": 720, "daily_cycles": ds["days"]}
    for t in ALL_TABLES:
        st = per_node["cass1"][t]
        live = int(st["space_used_live"])
        ratio = float(st["sstable_compression_ratio"])
        rows_in = rows_per_schema if t in RAW_TABLES else ""
        rec = {
            "table": t,
            "space_used_bytes_per_node": live,
            "space_used_mb_per_node": round(live / 2 ** 20, 1),
            "space_used_mb_cluster": round(sum(int(per_node[n][t]["space_used_live"]) for n in NODES) / 2 ** 20, 1),
            "partitions_estimate": st["number_of_partitions_estimate"],
            "partition_mean_bytes": st["compacted_partition_mean_bytes"],
            "partition_max_bytes": st["compacted_partition_maximum_bytes"],
            "compression_ratio": round(ratio, 3),
            "compression_savings_pct": round(100 * (1 - ratio), 1) if ratio > 0 else "",
            "sstables": st["sstable_count"],
            "rows": rows_in,
            "disk_bytes_per_row": round(live / rows_in, 1) if rows_in else "",
            "theory_rows_per_partition": theory_rows.get(t, ""),
            "theory_partition_bytes_256B": theory_rows[t] * ROW_SIZE_NOMINAL if t in RAW_TABLES else "",
        }
        rows.append(rec)
    write_csv("05_disk_usage.csv", rows)
    write_csv("05c_node_balance.csv", [
        {"node": n, **{t: round(int(per_node[n][t]["space_used_live"]) / 2 ** 20, 1) for t in RAW_TABLES},
         "local_write_count_hourly": per_node[n]["telemetry_hourly"]["local_write_count"],
         "local_read_count_hourly": per_node[n]["telemetry_hourly"]["local_read_count"]} for n in NODES])

COMPRESSIONS = [
    ("none", "{'enabled': 'false'}"),
    ("ZSTD", "{'class': 'ZstdCompressor', 'compression_level': 3}"),
    ("Deflate", "{'class': 'DeflateCompressor'}"),
    ("LZ4", "{'class': 'LZ4Compressor'}"),
]

def stage_compression():
    (RESULTS / "05b_compression_read.csv").unlink(missing_ok=True)
    rows = []

    def measure(label, rewrite_s):
        st = tablestats("cass1", "telemetry_hourly")["telemetry_hourly"]
        rows.append({"compression": label, "space_used_mb": round(int(st["space_used_live"]) / 2 ** 20, 1),
                     "sstable_compression_ratio": (round(float(st["sstable_compression_ratio"]), 3)
                                                   if float(st["sstable_compression_ratio"]) > 0 else "—"),
                     "rewrite_seconds_3_nodes": rewrite_s})
        client(f"compread {label}")

    measure("LZ4", "")
    for label, opts in COMPRESSIONS:
        cql(f"ALTER TABLE {KS}.telemetry_hourly WITH compression = {opts};")
        t0 = time.time()
        for node in NODES:
            nodetool(node, f"upgradesstables -a {KS} telemetry_hourly", timeout=7200)
        took = round(time.time() - t0)
        log(f"telemetry_hourly rewritten with {label} in {took}s")
        if label == "LZ4":
            break
        measure(label, took)
    none_mb = next(r["space_used_mb"] for r in rows if r["compression"] == "none")
    for r in rows:
        r["savings_pct"] = round(100 * (1 - r["space_used_mb"] / none_mb), 1)
    write_csv("05a_compression_disk.csv", rows)

TTL_POLICY = [
    ("telemetry_hourly", 90 * 86400, "сирі дані 1 Гц/5 с — 90 днів оперативного зберігання"),
    ("telemetry_daily", 90 * 86400, "сирі дані (денні партиції) — 90 днів"),
    ("telemetry_hourly_agg", 2 * 365 * 86400, "погодинні агрегати — 2 роки для звітності"),
    ("daily_cycles", 0, "добові цикли — безстроково (деградація батарей, гарантія)"),
]

def stage_ttl():
    client("ttl")
    out = []
    for table, ttl, why in TTL_POLICY:
        cql(f"ALTER TABLE {KS}.{table} WITH default_time_to_live = {ttl};")
        out.append({"table": table, "default_time_to_live_s": ttl,
                    "days": round(ttl / 86400) if ttl else "∞", "reason": why})
    write_csv("07_ttl_policy.csv", out)

def stage_second():
    days = int(os.environ.get("BESS_SECOND_DAYS", 30))
    if days < 2:
        sys.exit("BESS_SECOND_DAYS must be at least 2")

    def second(cmd):
        sh_stream(f"docker exec -e BESS_DAYS={days} -e BESS_STEP_S=1 cass-client "
                  f"python /lab/scripts/bess3_second.py {cmd}")

    tables = {"telemetry_second": 600, "telemetry_hourly_1hz": 3600, "telemetry_simple_1hz": days * 86400}
    second("load")
    flush_compact(" ".join(tables))
    rows = {"telemetry_simple_1hz": days * 86400}
    out = []
    for t, per_partition in tables.items():
        st = tablestats("cass1", t)[t]
        n, live = rows.get(t, days * 86400 * DEVICES), int(st["space_used_live"])
        out.append({"table": t, "rows": n, "rows_per_partition": per_partition,
                    "partitions_estimate": st["number_of_partitions_estimate"],
                    "partition_mean_bytes": st["compacted_partition_mean_bytes"],
                    "partition_max_bytes": st["compacted_partition_maximum_bytes"],
                    "space_used_mb_per_node": round(live / 2 ** 20, 1),
                    "disk_bytes_per_row": round(live / n, 1),
                    "compression_ratio": round(float(st["sstable_compression_ratio"]), 3)})
    write_csv("08b_second_disk.csv", out)
    save_raw("second_tablehistograms.txt", "\n".join(nodetool("cass1", f"tablehistograms {KS} {t}") for t in tables))
    save_raw("second_large_partition_warnings.txt",
             sh("docker logs cass1 2>&1 | grep -i 'large partition' | tail -20", check=False))
    second("bench")

def stage_ops():
    snap = []
    for node in NODES:
        snap.append(f"== {node}\n" + nodetool(node, f"snapshot -t lab3_final {KS}"))
    snap.append(nodetool("cass1", "listsnapshots"))
    save_raw("snapshot.txt", "\n".join(snap))
    save_raw("describe_keyspace_final.cql", cql(f"DESCRIBE KEYSPACE {KS}"))
    save_raw("nodetool_status_final.txt", nodetool("cass1", f"status {KS}"))

def stage_plots():
    client("plots")

def md_table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)

def human(nbytes):
    n = float(nbytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024

def stage_report():
    ds = json.loads((RESULTS / "01_dataset.json").read_text())
    out = ["# Результати вимірювань — ЛР3, варіант 10 (BESS), підваріант A\n",
           f"Кластер: 3 вузли Cassandra 4.1 (Docker), keyspace RF=3, NetworkTopologyStrategy; "
           f"запити LOCAL_QUORUM, драйвер token-aware.  \n"
           f"Дані: {ds['devices']} BESS × {ds['days']} днів × крок {ds['step_s']} с = "
           f"**{ds['rows_per_schema']:,} записів на схему**; частка подій відхилення частоти "
           f"(|Δf| ≥ 0.1 Гц) {ds['freq_alert_share_pct']}%, записів з ефективністю < 88% "
           f"{ds['low_eff_share_pct']}%. Режими: {ds['mode_share_pct']}.\n"]

    rl = read_csv("03_read_latency.csv")
    if rl:
        out.append("## Таблиця 1 — Read latency (100 ітерацій, випадковий пристрій і момент)\n")
        out.append(md_table(["Query", "Схема", "Партицій", "Рядків", "Avg (ms)", "p50", "p95", "p99", "Max"],
                            [[r["query"], r["schema"], r["partitions_read"], r["rows_avg"], r["avg_ms"], r["p50_ms"],
                              r["p95_ms"], r["p99_ms"], r["max_ms"]] for r in rl]))
        out.append("")

    wt = read_csv("02_write_throughput.csv")
    if wt:
        out.append("## Таблиця 2 — Write throughput\n")
        out.append(md_table(["Схема", "Рядків", "Час (s)", "Writes/s", "Batch size", "Avg batch lat (ms)",
                             "p95 batch (ms)", "p99 batch (ms)", "Avg на рядок (ms)", "Повторів"],
                            [[r["schema"], f"{int(r['rows']):,}", r["seconds"], r["rows_per_sec"], r["batch_rows"],
                              r["batch_lat_avg_ms"], r["batch_lat_p95_ms"], r["batch_lat_p99_ms"],
                              r["row_lat_avg_ms"], r["retried_batches"]] for r in wt]))
        out.append("")

    du = read_csv("05_disk_usage.csv")
    if du:
        out.append("## Таблиця 3 — Використання диску (nodetool tablestats, після major compaction)\n")
        out.append(md_table(["Таблиця", "На вузол", "Кластер (×3)", "Партицій", "Avg partition", "Max partition",
                             "Compression ratio", "Економія", "Байт/рядок на диску"],
                            [[r["table"], f"{r['space_used_mb_per_node']} MB", f"{r['space_used_mb_cluster']} MB",
                              r["partitions_estimate"], human(r["partition_mean_bytes"]),
                              human(r["partition_max_bytes"]), r["compression_ratio"],
                              f"{r['compression_savings_pct']}%", r["disk_bytes_per_row"]] for r in du]))
        out.append("\nCompression ratio = compressed / original (як у методичці); економія = 1 − ratio. "
                   "Розмір партиції — нестиснений (Compacted partition mean/max).\n")
        out.append("### Теорія vs факт (розмір партиції)\n")
        out.append(md_table(["Схема", "Записів/партиція", "Теорія (×256 B)", "Факт avg (нестиснено)",
                             "Факт байт/запис"],
                            [[r["table"], r["theory_rows_per_partition"], human(r["theory_partition_bytes_256B"]),
                              human(r["partition_mean_bytes"]),
                              round(int(r["partition_mean_bytes"]) / int(r["theory_rows_per_partition"]), 1)]
                             for r in du if r["table"] in RAW_TABLES]))
        out.append("")
        nb = read_csv("05c_node_balance.csv")
        if nb:
            out.append("### Розподіл між вузлами (MB на вузол)\n")
            out.append(md_table(list(nb[0].keys()), [list(r.values()) for r in nb]))
            out.append("")

    mv = read_csv("04_mv_filters.csv")
    if mv:
        out.append("## Таблиця 4 — Вплив Materialized Views (50 ітерацій, доба по всьому флоту)\n")
        rows = []
        for r in mv:
            base = next((x for x in mv if x["filter"] == r["filter"] and x["method"].startswith("Hourly + ")), None)
            speed = (round(float(base["avg_ms"]) / float(r["avg_ms"]), 1)
                     if base and r["avg_ms"] and float(r["avg_ms"]) else "")
            rows.append([r["filter"], r["method"], r["rows_avg"], r["avg_ms"] or "timeout", r["p95_ms"],
                         r["p99_ms"], f"{speed}x" if speed else ""])
        out.append(md_table(["Фільтр", "Метод", "Рядків/доба", "Avg (ms)", "p95", "p99",
                             "Прискорення vs Hourly+ALLOW FILTERING"], rows))
        out.append("")
        ow = read_csv("04b_mv_write_overhead.csv")
        if ow:
            out.append("### Ціна MV на запис (той самий набір рядків)\n")
            out.append(md_table(list(ow[0].keys()), [list(r.values()) for r in ow]))
            out.append("")
        bld = read_csv("04c_mv_build.csv")
        if bld:
            out.append(f"Побудова обох MV на {ds['rows_per_schema']:,} рядків: {bld[0]['build_seconds']} s.\n")

    cd = read_csv("05a_compression_disk.csv")
    cr = read_csv("05b_compression_read.csv")
    if cd:
        out.append("## Таблиця 5 — Підваріант A: стиснення telemetry_hourly\n")
        lat = {(r["compression"], r["query"][:2]): r for r in cr}
        out.append(md_table(["Алгоритм", "MB на вузол", "Ratio (compressed/original)", "Економія vs none",
                             "Перезапис 3 вузлів (s)", "Q2 6h avg/p95 (ms)", "Q3 day avg/p95 (ms)"],
                            [[r["compression"], r["space_used_mb"], r["sstable_compression_ratio"],
                              f"{r['savings_pct']}%", r["rewrite_seconds_3_nodes"] or "—",
                              f"{lat[(r['compression'], 'Q2')]['avg_ms']} / {lat[(r['compression'], 'Q2')]['p95_ms']}"
                              if (r["compression"], "Q2") in lat else "",
                              f"{lat[(r['compression'], 'Q3')]['avg_ms']} / {lat[(r['compression'], 'Q3')]['p95_ms']}"
                              if (r["compression"], "Q3") in lat else ""] for r in cd]))
        out.append("")
        hourly = next((r for r in du if r["table"] == "telemetry_hourly"), None)
        if hourly:
            rows_per_sec_fleet = {"5 с (як у ЛР1)": DEVICES / STEP_S, "1 Гц (варіант ЛР3)": DEVICES / 1}
            proj = []
            rows_total = int(hourly["rows"])
            for r in cd:
                bpr = float(r["space_used_mb"]) * 2 ** 20 / rows_total
                for label, rps in rows_per_sec_fleet.items():
                    year_rows = rps * 365 * 86400
                    year = bpr * year_rows * 3
                    proj.append([r["compression"], label, round(bpr, 1), f"{year_rows / 1e6:.0f}M",
                                 human(year), human(year * 90 / 365)])
            out.append("### Прогноз диску за рік (сирі дані telemetry_hourly, RF=3, весь кластер)\n")
            out.append(md_table(["Алгоритм", "Частота", "Байт/рядок (1 репліка)", "Рядків/рік",
                                 "Рік без TTL", "Steady state з TTL 90 днів"], proj))
            agg = next((r for r in du if r["table"] == "telemetry_hourly_agg"), None)
            if agg:
                agg_bpr = int(agg["space_used_bytes_per_node"]) / (DEVICES * 24 * ds["days"])
                out.append(f"\nАгрегати: {round(agg_bpr)} байт/рядок, {DEVICES * 8760:,} рядків/рік → "
                           f"{human(agg_bpr * DEVICES * 8760 * 3)} на рік на весь кластер.\n")

    tp = read_csv("07_ttl_policy.csv")
    td = read_csv("07_ttl_demo.csv")
    if tp:
        out.append("## Таблиця 6 — Підваріант A: TTL\n")
        out.append(md_table(["Таблиця", "default_time_to_live (s)", "Днів", "Обґрунтування"],
                            [list(r.values()) for r in tp]))
        if td:
            out.append("\nДемо (default_time_to_live = 60 s, 60 з 720 рядків — USING TTL 20): " +
                       ", ".join(f"t+{r['seconds_after_insert']}s → {r['rows_visible']}" for r in td) + " рядків.\n")
    (RESULTS / "REPORT_TABLES.md").write_text("\n".join(out) + "\n")
    log("saved results/REPORT_TABLES.md")

STAGES = {
    "status": stage_status, "schema": stage_schema, "load": stage_load, "mv": stage_mv,
    "compact": stage_compact, "bench": stage_bench, "filters": stage_filters, "mvwrite": stage_mvwrite,
    "disk": stage_disk, "compression": stage_compression, "ttl": stage_ttl, "ops": stage_ops,
    "plots": stage_plots, "report": stage_report, "second": stage_second,
}
ORDER = ["status", "schema", "load", "mv", "compact", "bench", "filters", "mvwrite", "disk",
         "compression", "ttl", "ops", "plots", "report"]

def main():
    RAW.mkdir(parents=True, exist_ok=True)
    names = sys.argv[1:] or ["all"]
    if names == ["all"]:
        names = ORDER
    for name in names:
        if name not in STAGES:
            sys.exit(__doc__)
        load = os.getloadavg()
        log(f"=== {name} (load {load[0]:.1f} {load[1]:.1f} {load[2]:.1f}) ===")
        t0 = time.time()
        STAGES[name]()
        log(f"=== {name} done in {time.time() - t0:.0f}s ===")

if __name__ == "__main__":
    main()
