#!/usr/bin/env python3
import csv
import json
import re
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
RAW = RESULTS / "raw"
BOOTSTRAP = "kafka:19092"
PAYLOAD = "/lab/data/bess_payloads.txt"

LAT_RECORDS, LAT_RATE = 6000, 400
TPUT_RECORDS = 1_000_000
CONSUMER_RECORDS = 500_000
BOUNDED = {"retention.bytes": 268435456, "segment.bytes": 67108864}

BATCH_SIZES = [16384, 65536, 262144]
LINGERS = [0, 10, 50]
SUBA_BATCH_SIZES = [2048, 4096, 8192, 16384]
SUBA_LINGERS = [0, 1, 2, 3, 5]
COMPRESSIONS = ["none", "snappy", "lz4", "zstd"]
PARTITION_COUNTS = [4, 6, 8]
JITTER_LEVELS = [(0, 0), (1, 0.5), (2, 1), (5, 2), (10, 5)]

SUMMARY_RE = re.compile(
    r"(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), ([\d.]+) ms avg latency, "
    r"([\d.]+) ms max latency, (\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99.9th")
METRIC_RE = re.compile(r"^producer-metrics:([\w-]+):\{client-id=[^}]*\}\s*:\s*([-\d.NaEInfity]+)", re.M)
CPU_RE = re.compile(r"CPUTIME ([\d.]+) ([\d.]+) ([\d.]+)")
METRICS_KEPT = ["batch-size-avg", "compression-rate-avg", "record-size-avg",
                "records-per-request-avg", "request-latency-avg", "outgoing-byte-rate",
                "bufferpool-wait-ratio", "requests-in-flight", "record-queue-time-avg"]

def kexec(cmd, check=True, capture=True):
    proc = subprocess.run(
        ["docker", "compose", "exec", "-T", "client", "sh", "-c", cmd],
        cwd=ROOT, text=True, capture_output=capture)
    if check and proc.returncode != 0:
        raise RuntimeError(f"command failed ({proc.returncode}): {cmd}\n{proc.stdout}\n{proc.stderr}")
    return (proc.stdout or "") + (proc.stderr or "")

def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

def topic_exists(name):
    out = kexec(f"kafka-topics.sh --bootstrap-server {BOOTSTRAP} --list")
    return name in out.split()

def create_topic(name, partitions, configs=None, recreate=False):
    if recreate and topic_exists(name):
        kexec(f"kafka-topics.sh --bootstrap-server {BOOTSTRAP} --delete --topic {name}")
        for _ in range(60):
            if not topic_exists(name):
                break
            time.sleep(1)
    cfg = " ".join(f"--config {k}={v}" for k, v in (configs or {}).items())
    kexec(f"kafka-topics.sh --bootstrap-server {BOOTSTRAP} --create --if-not-exists "
          f"--topic {name} --partitions {partitions} --replication-factor 1 {cfg}")

def perf_test(tag, topic, records, rate, props, payload=f"--payload-file {PAYLOAD}"):
    prop_str = " ".join(f"{k}={v}" for k, v in props.items())
    cmd = (f"/usr/bin/time -f 'CPUTIME %e %U %S' kafka-producer-perf-test.sh --topic {topic} "
           f"--num-records {records} --throughput {rate} {payload} "
           f"--producer-props bootstrap.servers={BOOTSTRAP} {prop_str} --print-metrics")
    out = kexec(cmd)
    RAW.mkdir(parents=True, exist_ok=True)
    (RAW / f"{tag}.txt").write_text(f"$ {cmd}\n\n{out}")
    return parse_perf(out)

def parse_perf(out):
    m = SUMMARY_RE.search(out)
    if not m:
        raise RuntimeError(f"cannot parse perf-test output:\n{out[-2000:]}")
    res = {
        "records": int(m.group(1)), "rec_per_sec": float(m.group(2)), "mb_per_sec": float(m.group(3)),
        "lat_avg": float(m.group(4)), "lat_max": float(m.group(5)), "p50": int(m.group(6)),
        "p95": int(m.group(7)), "p99": int(m.group(8)), "p999": int(m.group(9)),
    }
    metrics = dict(METRIC_RE.findall(out))
    for key in METRICS_KEPT:
        try:
            res[key] = round(float(metrics.get(key, "nan")), 3)
        except ValueError:
            res[key] = ""
    cpu = CPU_RE.search(out)
    if cpu:
        res["wall_s"], res["cpu_user_s"], res["cpu_sys_s"] = (float(x) for x in cpu.groups())
    return res

def write_csv(name, rows):
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / name
    keys = []
    for row in rows:
        keys += [k for k in row if k not in keys]
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=keys)
        writer.writeheader()
        writer.writerows(rows)
    log(f"saved {path.relative_to(ROOT)}")

def read_csv(name):
    path = RESULTS / name
    if not path.exists():
        return []
    with path.open() as f:
        return list(csv.DictReader(f))

def topic_size_bytes(topic):
    out = kexec(f"kafka-log-dirs.sh --bootstrap-server {BOOTSTRAP} --describe --topic-list {topic}")
    data = json.loads(next(line for line in out.splitlines() if line.startswith("{")))
    return sum(p["size"] for b in data["brokers"] for d in b["logDirs"] for p in d["partitions"])

def producer_props(batch, linger, compression="none"):
    return {"batch.size": batch, "linger.ms": linger, "compression.type": compression, "acks": 1}

def run_grid(tag_prefix, topic, batches, lingers, payload=f"--payload-file {PAYLOAD}"):
    rows = []
    for batch in batches:
        for linger in lingers:
            props = producer_props(batch, linger)
            log(f"{tag_prefix}: batch={batch} linger={linger} (latency @ {LAT_RATE} rec/s)")
            lat = perf_test(f"{tag_prefix}_b{batch}_l{linger}_lat", topic, LAT_RECORDS, LAT_RATE, props, payload)
            log(f"{tag_prefix}: batch={batch} linger={linger} (max throughput)")
            tput = perf_test(f"{tag_prefix}_b{batch}_l{linger}_tput", topic, TPUT_RECORDS, -1, props, payload)
            rows.append({
                "batch_size": batch, "linger_ms": linger,
                "max_rec_per_sec": tput["rec_per_sec"], "max_mb_per_sec": tput["mb_per_sec"],
                "lat_avg": lat["lat_avg"], "p50": lat["p50"], "p95": lat["p95"], "p99": lat["p99"],
                "lat_max": lat["lat_max"],
                "batch_size_avg_at_400": lat["batch-size-avg"],
                "batch_size_avg_at_max": tput["batch-size-avg"],
                "lat_avg_at_max": tput["lat_avg"],
            })
    return rows

def stage_setup():
    log("creating topics")
    create_topic("bess-main", 6)
    create_topic("bess-batch-test", 4, BOUNDED)
    create_topic("bess-realtime", 6)
    for algo in COMPRESSIONS:
        create_topic(f"bess-comp-{algo}", 4)
    for p in PARTITION_COUNTS:
        create_topic(f"bess-part-{p}", p, BOUNDED)
    print(kexec(f"kafka-topics.sh --bootstrap-server {BOOTSTRAP} --describe --topic bess-main"))
    print(kexec(f"kafka-topics.sh --bootstrap-server {BOOTSTRAP} --list"))

def stage_batch():
    write_csv("01_batch_linger.csv", run_grid("batch", "bess-batch-test", BATCH_SIZES, LINGERS))

def stage_suba():
    write_csv("02_suba_lowlatency.csv", run_grid("suba", "bess-batch-test", SUBA_BATCH_SIZES, SUBA_LINGERS))

def stage_compression():
    rows = []
    for algo in COMPRESSIONS:
        topic = f"bess-comp-{algo}"
        create_topic(topic, 4, recreate=True)
        props = producer_props(65536, 10, algo)
        log(f"compression={algo} (max throughput, batch 64KB, linger 10)")
        tput = perf_test(f"comp_{algo}_tput", topic, TPUT_RECORDS, -1, props)
        size = topic_size_bytes(topic)
        log(f"compression={algo} (latency @ {LAT_RATE} rec/s)")
        lat = perf_test(f"comp_{algo}_lat", f"bess-batch-test", LAT_RECORDS, LAT_RATE, props)
        rt = perf_test(f"comp_{algo}_lat_rt", f"bess-batch-test", LAT_RECORDS, LAT_RATE,
                       producer_props(8192, 0, algo))
        rows.append({
            "compression": algo,
            "max_rec_per_sec": tput["rec_per_sec"], "max_mb_per_sec": tput["mb_per_sec"],
            "compression_rate_avg": tput["compression-rate-avg"],
            "disk_bytes": size,
            "lat_avg": lat["lat_avg"], "p50": lat["p50"], "p95": lat["p95"],
            "compression_rate_at_400": lat["compression-rate-avg"],
            "rt_lat_avg": rt["lat_avg"], "rt_p50": rt["p50"], "rt_p95": rt["p95"],
            "rt_compression_rate": rt["compression-rate-avg"],
            "cpu_s_producer": round(tput.get("cpu_user_s", 0) + tput.get("cpu_sys_s", 0), 2),
            "wall_s_producer": tput.get("wall_s", ""),
        })
    base = next(r["disk_bytes"] for r in rows if r["compression"] == "none")
    for r in rows:
        r["ratio_disk_pct"] = round(100 * (1 - r["disk_bytes"] / base), 1)
        try:
            r["ratio_metric_pct"] = round(100 * (1 - float(r["compression_rate_avg"])), 1)
            r["ratio_at_400_pct"] = round(100 * (1 - float(r["compression_rate_at_400"])), 1)
            r["rt_ratio_pct"] = round(100 * (1 - float(r["rt_compression_rate"])), 1)
        except ValueError:
            pass
    write_csv("03_compression.csv", rows)

def stage_partitions():
    rows = []
    for p in PARTITION_COUNTS:
        topic = f"bess-part-{p}"
        props = producer_props(65536, 10, "lz4")
        log(f"partitions={p}: 1 producer, max throughput")
        single = perf_test(f"part_{p}_single", topic, TPUT_RECORDS, -1, props)
        log(f"partitions={p}: 4 parallel producers, max throughput")
        prop_str = " ".join(f"{k}={v}" for k, v in props.items())
        one = (f"kafka-producer-perf-test.sh --topic {topic} --num-records {TPUT_RECORDS // 2} --throughput -1 "
               f"--payload-file {PAYLOAD} --producer-props bootstrap.servers={BOOTSTRAP} {prop_str}")
        out = kexec(" & ".join(f"({one} > /tmp/pp{i}.log 2>&1)" for i in range(4))
                    + " ; wait; cat /tmp/pp*.log")
        (RAW / f"part_{p}_parallel.txt").write_text(out)
        parallel = [parse_one(m) for m in SUMMARY_RE.finditer(out)]
        log(f"partitions={p}: consumer perf test")
        cons = consumer_perf(topic, CONSUMER_RECORDS, f"part_{p}_consumer")
        rows.append({
            "partitions": p,
            "single_rec_per_sec": single["rec_per_sec"],
            "parallel4_rec_per_sec": round(sum(x["rec_per_sec"] for x in parallel), 1),
            "parallel4_lat_avg": round(sum(x["lat_avg"] for x in parallel) / max(1, len(parallel)), 2),
            "consumer_rec_per_sec": cons.get("nMsg.sec", ""),
            "consumer_mb_per_sec": cons.get("MB.sec", ""),
        })
    base_s, base_p = rows[0]["single_rec_per_sec"], rows[0]["parallel4_rec_per_sec"]
    for r in rows:
        r["single_scaling"] = round(r["single_rec_per_sec"] / base_s, 2)
        r["parallel4_scaling"] = round(r["parallel4_rec_per_sec"] / base_p, 2)
    write_csv("04_partitions_throughput.csv", rows)

    log("key-based / custom partitioning distribution (Python)")
    out = kexec("python3 /lab/scripts/partition_strategies.py")
    (RAW / "part_strategies.txt").write_text(out)
    print(out)

def parse_one(m):
    return {"rec_per_sec": float(m.group(2)), "lat_avg": float(m.group(4))}

def consumer_perf(topic, messages, tag):
    out = kexec(f"kafka-consumer-perf-test.sh --bootstrap-server {BOOTSTRAP} --topic {topic} "
                f"--messages {messages} --timeout 60000 --group perf-{tag}-{int(time.time())}")
    (RAW / f"{tag}.txt").write_text(out)
    lines = [l for l in out.splitlines() if l.strip()]
    header_idx = next(i for i, l in enumerate(lines) if l.startswith("start.time"))
    keys = [k.strip() for k in lines[header_idx].split(",")]
    vals = [v.strip() for v in lines[header_idx + 1].split(",")]
    return dict(zip(keys, vals))

def stage_consumer():
    log("consumer perf test on bess-batch-test")
    res = consumer_perf("bess-batch-test", CONSUMER_RECORDS, "consumer_batch_test")
    write_csv("05_consumer.csv", [res])

def stage_lag():
    log("consumer lag demo (fast vs slow SCADA consumer)")
    out = kexec("python3 /lab/scripts/lag_monitor.py")
    (RAW / "lag_monitor.txt").write_text(out)
    print(out)
    out = kexec(f"kafka-consumer-groups.sh --bootstrap-server {BOOTSTRAP} --describe --group bess-scada-slow",
                check=False)
    (RAW / "lag_consumer_groups_describe.txt").write_text(out)
    print(out)

def stage_alerts():
    log("grid_frequency alerts: end-to-end latency producer -> consumer")
    out = kexec("python3 /lab/scripts/alerts_e2e.py")
    (RAW / "alerts_e2e.txt").write_text(out)
    print(out)

def stage_jitter():
    rows = []
    try:
        for delay, jitter in JITTER_LEVELS:
            kexec("tc qdisc del dev eth0 root", check=False)
            if delay:
                kexec(f"tc qdisc add dev eth0 root netem delay {delay}ms {jitter}ms distribution normal")
            for batch, linger in [(8192, 0), (65536, 10)]:
                log(f"jitter delay={delay}ms+-{jitter}ms batch={batch} linger={linger}")
                r = perf_test(f"jitter_d{delay}_b{batch}_l{linger}", "bess-batch-test",
                              LAT_RECORDS, LAT_RATE, producer_props(batch, linger))
                rows.append({"netem_delay_ms": delay, "netem_jitter_ms": jitter,
                             "batch_size": batch, "linger_ms": linger,
                             "lat_avg": r["lat_avg"], "p50": r["p50"], "p95": r["p95"],
                             "p99": r["p99"], "lat_max": r["lat_max"], "rec_per_sec": r["rec_per_sec"]})
    finally:
        kexec("tc qdisc del dev eth0 root", check=False)
    write_csv("06_jitter.csv", rows)

def md_table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines)

def kb(n):
    n = int(float(n))
    return f"{n // 1024}KB" if n >= 1024 else f"{n}B"

def stage_report():
    parts = ["# Результати вимірювань — Варіант 10 (BESS), підваріант A\n",
             f"Навантаження для latency-тестів: {LAT_RECORDS} записів @ {LAT_RATE} rec/s; "
             f"для throughput-тестів: {TPUT_RECORDS} записів, --throughput -1 (без обмеження).\n"]

    rows = read_csv("01_batch_linger.csv")
    if rows:
        parts.append("## Таблиця 1 — batch.size × linger.ms (9 тестів)\n")
        parts.append(md_table(
            ["Конфігурація", "Max rec/s", "MB/s", "Avg lat @400 (ms)", "p50", "p95", "p99", "Avg batch @400 (B)"],
            [[f"{kb(r['batch_size'])}, {r['linger_ms']}ms", r["max_rec_per_sec"], r["max_mb_per_sec"],
              r["lat_avg"], r["p50"], r["p95"], r["p99"], r["batch_size_avg_at_400"]] for r in rows]))
        best_t = max(rows, key=lambda r: float(r["max_rec_per_sec"]))
        best_l = min(rows, key=lambda r: (float(r["p95"]), float(r["lat_avg"])))
        parts.append(f"\nMax throughput: {kb(best_t['batch_size'])}, {best_t['linger_ms']}ms → "
                     f"{best_t['max_rec_per_sec']} rec/s  \n"
                     f"Min latency: {kb(best_l['batch_size'])}, {best_l['linger_ms']}ms → "
                     f"avg {best_l['lat_avg']} ms, p95 {best_l['p95']} ms\n")

    rows = read_csv("02_suba_lowlatency.csv")
    if rows:
        parts.append("## Таблиця 1A — підваріант A: batch ≤ 16KB × linger.ms = 0,1,2,3,5\n")
        parts.append(md_table(
            ["batch.size", "linger.ms", "p50 (ms)", "p95 (ms)", "p99 (ms)", "Avg (ms)", "Max rec/s"],
            [[kb(r["batch_size"]), r["linger_ms"], r["p50"], r["p95"], r["p99"], r["lat_avg"],
              r["max_rec_per_sec"]] for r in rows]))
        ok = [r for r in rows if float(r["p95"]) < 5]
        parts.append(f"\nКонфігурацій з p95 < 5 ms: {len(ok)} з {len(rows)}\n")

    rows = read_csv("03_compression.csv")
    if rows:
        parts.append("## Таблиця 2 — Compression (batch 64KB, linger 10ms)\n")
        parts.append(md_table(
            ["Алгоритм", "Max rec/s", "Avg lat @400 (ms)", "p95 @400", "Ratio (метрика)", "Ratio (диск)",
             "Ratio @400 rec/s", "Ratio 8KB/0ms", "CPU producer (s)"],
            [[r["compression"], r["max_rec_per_sec"], r["lat_avg"], r["p95"], f"{r.get('ratio_metric_pct', '')}%",
              f"{r['ratio_disk_pct']}%", f"{r.get('ratio_at_400_pct', '')}%", f"{r.get('rt_ratio_pct', '')}%",
              r["cpu_s_producer"]] for r in rows]))
        parts.append("\nRatio = 1 − compression-rate-avg (частка зекономлених байтів). "
                     "«Ratio (диск)» — економія розміру топіку відносно none.\n")

    rows = read_csv("04_partitions_throughput.csv")
    if rows:
        parts.append("## Таблиця 3 — Партиціонування (lz4, 64KB, 10ms)\n")
        parts.append(md_table(
            ["Партиції", "1 producer rec/s", "Scaling", "4 producers rec/s", "Scaling", "Consumer rec/s"],
            [[r["partitions"], r["single_rec_per_sec"], f"{r['single_scaling']}x", r["parallel4_rec_per_sec"],
              f"{r['parallel4_scaling']}x", r["consumer_rec_per_sec"]] for r in rows]))
        strat = RESULTS / "04_partition_strategies.csv"
        if strat.exists():
            srows = read_csv("04_partition_strategies.csv")
            parts.append("\n### Розподіл записів за стратегіями ключа\n")
            parts.append(md_table(
                ["Партиції", "Стратегія", "Зайнято партицій", "Max/avg (дисбаланс)", "Записів по партиціях"],
                [[r["partitions"], r["strategy"], r["used_partitions"], r["imbalance"], r["counts"]]
                 for r in srows]))
        parts.append("")

    rows = read_csv("06_jitter.csv")
    if rows:
        parts.append("## Таблиця 4 — Network jitter (tc netem на клієнті)\n")
        parts.append(md_table(
            ["Delay ± jitter", "Конфігурація", "p50", "p95", "p99", "Avg", "Max"],
            [[f"{r['netem_delay_ms']}±{r['netem_jitter_ms']} ms", f"{kb(r['batch_size'])}, {r['linger_ms']}ms",
              r["p50"], r["p95"], r["p99"], r["lat_avg"], r["lat_max"]] for r in rows]))
        parts.append("")

    for name, title in [("07_alerts_e2e.csv", "Таблиця 5 — grid_frequency алерти, end-to-end latency"),
                        ("08_lag.csv", None)]:
        rows = read_csv(name)
        if rows and title:
            parts.append(f"## {title}\n")
            parts.append(md_table(list(rows[0].keys()), [list(r.values()) for r in rows]))
            parts.append("")

    lag = read_csv("08_lag_summary.csv")
    if lag:
        parts.append("## Таблиця 6 — Consumer lag (producer 400 rec/s)\n")
        parts.append(md_table(list(lag[0].keys()), [list(r.values()) for r in lag]))
        parts.append("")

    out = RESULTS / "REPORT_TABLES.md"
    out.write_text("\n".join(parts) + "\n")
    log(f"saved {out.relative_to(ROOT)}")

PAYLOAD_100K = "/lab/data/bess_payloads_100k.txt"
UNIQUE = f"--payload-file {PAYLOAD_100K}"
REPEATS = 3
SNAPSHOT = ("cat /proc/uptime; grep usage_usec /sys/fs/cgroup/cpu.stat; "
            "grep -E '^(anon|file) ' /sys/fs/cgroup/memory.stat; grep eth0 /proc/net/dev; "
            "echo IO; cat /sys/fs/cgroup/io.stat")

def snapshot(service):
    out = subprocess.run(["docker", "exec", {"kafka": "kafka", "client": "kafka-client"}[service],
                          "sh", "-c", SNAPSHOT], text=True, capture_output=True, check=True).stdout
    eth = re.search(r"eth0:\s*(.+)", out).group(1).split()
    disk = out.split("IO\n", 1)[1]
    return {"t": float(out.split()[0]), "cpu": int(re.search(r"^usage_usec (\d+)", out, re.M).group(1)) / 1e6,
            "anon": int(re.search(r"^anon (\d+)", out, re.M).group(1)),
            "file": int(re.search(r"^file (\d+)", out, re.M).group(1)),
            "rx": int(eth[0]), "tx": int(eth[8]),
            "w": sum(int(x) for x in re.findall(r"wbytes=(\d+)", disk)),
            "r": sum(int(x) for x in re.findall(r"rbytes=(\d+)", disk))}

def profiled(run, warmup=6, window=10):
    box = {}

    def target():
        try:
            box["res"] = run()
        except Exception as exc:
            box["err"] = exc
        box["end"] = time.time()

    thread = threading.Thread(target=target)
    thread.start()
    time.sleep(warmup)
    names = ("kafka", "client")
    series = [{n: snapshot(n) for n in names}]
    for _ in range(4):
        time.sleep(window / 4)
        series.append({n: snapshot(n) for n in names})
    closed = time.time()
    thread.join()
    if "err" in box:
        raise box["err"]
    if box["end"] < closed:
        raise RuntimeError("load finished before the measurement window closed; increase num-records")
    a, b = series[0], series[-1]
    mb = 1024 * 1024
    use = {}
    for n, title in (("kafka", "broker"), ("client", "client")):
        dt = b[n]["t"] - a[n]["t"]
        use[f"{title}_cpu_pct"] = round(100 * (b[n]["cpu"] - a[n]["cpu"]) / dt, 1)
        use[f"{title}_mem_anon_mb"] = round(max(x[n]["anon"] for x in series) / mb)
    dt = b["kafka"]["t"] - a["kafka"]["t"]
    use["broker_page_cache_mb"] = round(max(x["kafka"]["file"] for x in series) / mb)
    use["net_in_mb_s"] = round((b["kafka"]["rx"] - a["kafka"]["rx"]) / dt / mb, 2)
    use["disk_write_mb_s"] = round((b["kafka"]["w"] - a["kafka"]["w"]) / dt / mb, 2)
    return box["res"], use

def repeated(tag, topic, records, props, payload=UNIQUE):
    runs = [perf_test(f"{tag}_r{i + 1}", topic, records, -1, props, payload) for i in range(REPEATS)]
    runs.sort(key=lambda r: r["rec_per_sec"])
    med = dict(runs[len(runs) // 2])
    med["rps_min"], med["rps_max"] = runs[0]["rec_per_sec"], runs[-1]["rec_per_sec"]
    return med

def ensure_unique_payload():
    path = ROOT / "data" / Path(PAYLOAD_100K).name
    if not path.exists():
        subprocess.run([sys.executable, str(ROOT / "scripts/gen_data.py"), "100000", path.name], check=True)
    create_topic("bess-general", 4, BOUNDED)

def stage_linger100():
    ensure_unique_payload()
    write_csv("09_linger_0_5_50_100.csv", run_grid("general", "bess-general", BATCH_SIZES, [0, 5, 50, 100], UNIQUE))

def stage_producer():
    ensure_unique_payload()
    rows = []
    for mem in (1, 4, 16, 32, 64, 128):
        log(f"buffer.memory={mem}MB, max throughput x{REPEATS}")
        r = repeated(f"buffer_{mem}mb", "bess-general", TPUT_RECORDS,
                     {**producer_props(65536, 10), "buffer.memory": mem * 1048576})
        rows.append({"buffer_memory_mb": mem, "rec_per_sec": r["rec_per_sec"], "rps_min": r["rps_min"],
                     "rps_max": r["rps_max"], "lat_avg": r["lat_avg"], "p50": r["p50"], "p95": r["p95"],
                     "p99": r["p99"], "wait_ratio": r["bufferpool-wait-ratio"],
                     "batch_avg": r["batch-size-avg"]})
    write_csv("10_buffer_memory.csv", rows)

    rows = []
    try:
        for delay in (0, 5):
            kexec("tc qdisc del dev eth0 root", check=False)
            if delay:
                kexec(f"tc qdisc add dev eth0 root netem delay {delay}ms limit 100000")
            for inflight in (1, 2, 5, 10):
                log(f"max.in.flight={inflight}, network delay {delay}ms")
                props = {**producer_props(65536, 10), "enable.idempotence": "false",
                         "max.in.flight.requests.per.connection": inflight}
                r = repeated(f"inflight_{inflight}_d{delay}", "bess-general", TPUT_RECORDS, props)
                lat = perf_test(f"inflight_{inflight}_d{delay}_lat", "bess-general", LAT_RECORDS, LAT_RATE,
                                {**props, "batch.size": 8192, "linger.ms": 0}, UNIQUE)
                rows.append({"net_delay_ms": delay, "max_in_flight": inflight,
                             "rec_per_sec": r["rec_per_sec"], "rps_min": r["rps_min"],
                             "rps_max": r["rps_max"], "lat_avg_at_max": r["lat_avg"], "p95_at_max": r["p95"],
                             "rt_p50": lat["p50"], "rt_p95": lat["p95"], "rt_p99": lat["p99"],
                             "rt_avg": lat["lat_avg"]})
    finally:
        kexec("tc qdisc del dev eth0 root", check=False)
    write_csv("10_max_in_flight.csv", rows)

def stage_profiles():
    ensure_unique_payload()
    rows = []
    for name, batch, linger, algo in [("frequency regulation", 8192, 0, "none"),
                                      ("SOC monitoring (measured)", 65536, 10, "lz4"),
                                      ("SOC optimization", 131072, 25, "lz4"),
                                      ("archive", 262144, 50, "zstd"),
                                      ("arbitrage analytics", 524288, 100, "zstd")]:
        log(f"profile {name}: {batch}/{linger}/{algo}")
        props = producer_props(batch, linger, algo)
        tag = f"profile_b{batch}_l{linger}_{algo}"
        r = repeated(tag, "bess-general", TPUT_RECORDS, props)
        lat = perf_test(f"{tag}_lat", "bess-general", LAT_RECORDS, LAT_RATE, props, UNIQUE)
        rows.append({"profile": name, "batch_size": batch, "linger_ms": linger, "compression": algo,
                     "rec_per_sec": r["rec_per_sec"], "rps_min": r["rps_min"], "rps_max": r["rps_max"],
                     "saving_at_max_pct": round(100 * (1 - r["compression-rate-avg"]), 1),
                     "saving_at_400_pct": round(100 * (1 - lat["compression-rate-avg"]), 1),
                     "lat_avg": lat["lat_avg"], "p50": lat["p50"], "p95": lat["p95"], "p99": lat["p99"]})
    write_csv("09_profiles.csv", rows)

CODEC_RATE = 50_000

def stage_codecs():
    ensure_unique_payload()
    rows = []
    for algo in ["none", "gzip", "snappy", "lz4", "zstd"]:
        props = producer_props(65536, 10, algo)
        topic = f"bess-codec-{algo}"
        create_topic(topic, 4, recreate=True)
        log(f"codec={algo}: max throughput x{REPEATS}")
        r = repeated(f"codec_{algo}_tput", topic, TPUT_RECORDS, props)
        size = topic_size_bytes(topic)
        dup = perf_test(f"codec_{algo}_800", "bess-general", TPUT_RECORDS, -1, props)
        log(f"codec={algo}: resources at {CODEC_RATE} rec/s")
        fixed, use = profiled(lambda: perf_test(f"codec_{algo}_fixed", "bess-general", CODEC_RATE * 22,
                                                CODEC_RATE, props, UNIQUE))
        lat = perf_test(f"codec_{algo}_lat", "bess-general", LAT_RECORDS, LAT_RATE, props, UNIQUE)
        rows.append({"compression": algo, "rec_per_sec": r["rec_per_sec"], "rps_min": r["rps_min"],
                     "rps_max": r["rps_max"],
                     "saving_pct": round(100 * (1 - r["compression-rate-avg"]), 1),
                     "saving_800_file_pct": round(100 * (1 - dup["compression-rate-avg"]), 1),
                     "disk_b_per_rec": round(size / (REPEATS * TPUT_RECORDS), 1),
                     "lat_avg_400": lat["lat_avg"], "p95_400": lat["p95"],
                     "fixed_rec_per_sec": fixed["rec_per_sec"], "fixed_lat_avg": fixed["lat_avg"],
                     "fixed_p95": fixed["p95"], **use})
        kexec(f"kafka-topics.sh --bootstrap-server {BOOTSTRAP} --delete --topic {topic}")
    write_csv("10_codecs.csv", rows)

def stage_serialization():
    ensure_unique_payload()
    subprocess.run(["docker", "compose", "--profile", "registry", "up", "-d", "--wait", "schema-registry", "serde"],
                   cwd=ROOT, check=True)
    time.sleep(10)
    proc = subprocess.run(["docker", "compose", "--profile", "registry", "exec", "-T", "serde",
                           "python3", "/lab/scripts/serialization.py"], cwd=ROOT, text=True, capture_output=True)
    (RAW / "serialization.txt").write_text(proc.stdout + proc.stderr)
    print(proc.stdout)
    if proc.returncode:
        raise RuntimeError(proc.stderr)

def stage_strategies():
    out = kexec("python3 /lab/scripts/partition_extra.py")
    (RAW / "partition_extra.txt").write_text(out)
    print(out)

def stage_resources():
    ensure_unique_payload()
    rows = []
    time.sleep(10)
    a = snapshot("kafka")
    time.sleep(10)
    b = snapshot("kafka")
    rows.append({"target_rate": 0, "rec_per_sec": 0,
                 "broker_cpu_pct": round(100 * (b["cpu"] - a["cpu"]) / (b["t"] - a["t"]), 1),
                 "broker_mem_anon_mb": round(b["anon"] / 1048576),
                 "broker_page_cache_mb": round(b["file"] / 1048576)})
    for rate in (400, 1000, 10_000, 50_000, 100_000, -1):
        records = 8_000_000 if rate < 0 else rate * 22
        log(f"resources at {rate} rec/s")
        res, use = profiled(lambda: perf_test(f"resources_{rate}", "bess-general", records, rate,
                                              producer_props(65536, 10), UNIQUE))
        rows.append({"target_rate": rate, "rec_per_sec": res["rec_per_sec"], "lat_avg": res["lat_avg"],
                     "p95": res["p95"], "p99": res["p99"], **use})
    write_csv("13_resources.csv", rows)

def stage_retention():
    records, rate = 600_000, 15_000
    seg = {"segment.bytes": 8388608}
    rows = []
    for name, cfg in [("7 days (default)", {}),
                      ("retention.ms=20s", {**seg, "retention.ms": 20000, "segment.ms": 10000}),
                      ("retention.bytes=16MB", {**seg, "retention.bytes": 16777216}),
                      ("compact", {**seg, "cleanup.policy": "compact", "min.cleanable.dirty.ratio": 0.01,
                                   "segment.ms": 10000})]:
        topic = "bess-retention-" + re.sub(r"\W+", "-", name).strip("-")
        create_topic(topic, 4, cfg, recreate=True)
        time.sleep(45)
        log(f"retention {name}: {records} keyed records at {rate} rec/s")
        before, peak, box = snapshot("kafka"), 0, {}
        thread = threading.Thread(target=lambda: box.update(
            out=kexec(f"python3 /lab/scripts/retention_load.py {topic} {records} {rate}")))
        thread.start()
        while thread.is_alive():
            time.sleep(5)
            peak = max(peak, topic_size_bytes(topic))
        thread.join()
        print(box["out"])
        after_load = topic_size_bytes(topic)
        time.sleep(75)
        after = snapshot("kafka")
        rows.append({"policy": name, "sent_mb": round(records * 302.7 / 1048576),
                     "peak_mb": round(max(peak, after_load) / 1048576, 1),
                     "final_mb": round(topic_size_bytes(topic) / 1048576, 1),
                     "disk_write_mb": round((after["w"] - before["w"]) / 1048576),
                     "disk_read_mb": round((after["r"] - before["r"]) / 1048576)})
        print(rows[-1])
        kexec(f"kafka-topics.sh --bootstrap-server {BOOTSTRAP} --delete --topic {topic}")
    write_csv("13_retention.csv", rows)

def stage_load():
    rows = []
    for name, records, size, rate in [("smart meters", 1_000_000, 256, 10_000),
                                      ("wind turbines", 100_000, 512, 1_000)]:
        topic = "load-" + name.replace(" ", "-")
        create_topic(topic, 6, recreate=True)
        for batch, linger, algo in [(16384, 0, "none"), (65536, 10, "lz4")]:
            log(f"load {name}: {records} x {size}B @ {rate}/s, {batch}/{linger}/{algo}")
            res, use = profiled(lambda: perf_test(
                f"load_{name.replace(' ', '_')}_b{batch}_l{linger}", topic, records, rate,
                producer_props(batch, linger, algo), f"--record-size {size}"), warmup=10, window=60)
            rows.append({"scenario": name, "records": records, "record_size": size, "target_rate": rate,
                         "batch_size": batch, "linger_ms": linger, "compression": algo,
                         **{k: res[k] for k in ("rec_per_sec", "mb_per_sec", "lat_avg", "p50", "p95", "p99",
                                                "p999", "lat_max")},
                         "saving_pct": round(100 * (1 - res["compression-rate-avg"]), 1), **use})
        cons = consumer_perf(topic, 2 * records, f"load_consumer_{topic}")
        rows[-1]["consumer_rec_per_sec"] = rows[-2]["consumer_rec_per_sec"] = cons["nMsg.sec"]
    write_csv("14_load_testing.csv", rows)

GENERAL_FILES = [
    ("09_linger_0_5_50_100.csv", "batch.size x linger.ms = 0, 5, 50, 100"),
    ("09_profiles.csv", "Профілі рекомендацій"), ("10_buffer_memory.csv", "buffer.memory"),
    ("10_max_in_flight.csv", "max.in.flight.requests.per.connection"),
    ("10_codecs.csv", f"Стиснення: ресурси при {CODEC_RATE} rec/s"),
    ("11_serialization.csv", "Формати серіалізації"), ("11_schema_evolution.csv", "Еволюція схеми Avro"),
    ("12_partition_region_time.csv", "Партиціонування за регіоном і часом"),
    ("13_resources.csv", "Профілювання ресурсів"), ("13_retention.csv", "Політики retention"),
    ("14_load_testing.csv", "Load testing")]

def stage_general_report():
    parts = ["# Результати загального завдання ЛР 1\n"]
    for name, title in GENERAL_FILES:
        rows = read_csv(name)
        if rows:
            parts.append(f"## {title} (`{name}`)\n")
            parts.append(md_table(list(rows[0]), [list(r.values()) for r in rows]) + "\n")
    (RESULTS / "REPORT_TABLES_GENERAL.md").write_text("\n".join(parts))
    log("saved results/REPORT_TABLES_GENERAL.md")

GENERAL = {
    "linger100": stage_linger100, "producer": stage_producer, "profiles": stage_profiles,
    "codecs": stage_codecs, "serialization": stage_serialization, "strategies": stage_strategies,
    "resources": stage_resources, "retention": stage_retention, "load": stage_load,
    "general_report": stage_general_report,
}

STAGES = {
    "setup": stage_setup, "batch": stage_batch, "suba": stage_suba, "compression": stage_compression,
    "partitions": stage_partitions, "consumer": stage_consumer, "lag": stage_lag, "alerts": stage_alerts,
    "jitter": stage_jitter, "report": stage_report,
}

def main():
    names = sys.argv[1:] or ["all"]
    if names == ["all"]:
        names = list(STAGES)
    elif names == ["general"]:
        names = list(GENERAL)
    stages = {**STAGES, **GENERAL}
    RAW.mkdir(parents=True, exist_ok=True)
    for name in names:
        if name not in stages:
            sys.exit(f"unknown stage {name}; choose from: all general {' '.join(stages)}")
        started = time.time()
        log(f"=== {name} ===")
        stages[name]()
        log(f"=== {name} done in {time.time() - started:.0f}s ===")

if __name__ == "__main__":
    main()
