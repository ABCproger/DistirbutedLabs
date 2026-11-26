#!/usr/bin/env python3
"""Lab 4, variant 10 (BESS), sub-variant A: orchestrator (runs on the host, Python 3.9+, stdlib only).

Drives the Kafka Streams app (container bess4-streams), the Cassandra sink + API (bess4-sink) and the Java
tools (bess4-tools: producer, semantics benchmark, latency probe, verifier) through `docker exec` /
`docker compose`. Results go to results/*.csv, results/raw/ and results/REPORT_TABLES.md.

Usage:
  python3 lab.py all          # setup crash semantics perf demo replay report (~40 min)
  python3 lab.py setup        # wait for Kafka/Cassandra, topics, Cassandra schema, device registry
  python3 lab.py crash        # fault tolerance: reference run, exactly_once_v2 and at_least_once with kill -9
  python3 lab.py semantics    # at-most-once / at-least-once / exactly-once: crash test, throughput, latency
  python3 lab.py perf         # Kafka Streams throughput: at_least_once vs exactly_once_v2 (commit intervals)
  python3 lab.py demo         # functional run: 30 min of event time -> Kafka -> Cassandra, KPIs per device
  python3 lab.py replay       # Event Sourcing replay vs stored SoH state, HTTP API dumps
  python3 lab.py live         # real-time producer (25 msg/s) for the dashboard, LIVE_SECONDS (default 900)
  python3 lab.py report       # results/REPORT_TABLES.md

Every stage starts from a clean pipeline (topics recreated, Cassandra tables truncated, fresh
application.id and consumer groups), so any stage can be re-run on its own.
"""
import csv
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
RAW = RESULTS / "raw"

KAFKA, CASS, STREAMS, SINK, TOOLS = "bess4-kafka", "bess4-cassandra", "bess4-streams", "bess4-sink", "bess4-tools"
PKG = "ua.lab4.bess"
KS = "bess_stream"
API = "http://localhost:8080"

TOPICS = {
    "bess-registry": (1, {"cleanup.policy": "compact"}),
    "bess-telemetry": (4, {}),
    "bess-telemetry-dlq": (1, {}),
    "bess-events": (4, {"retention.ms": "-1"}),
    "bess-fr-1m": (4, {}),
    "bess-health-state": (4, {"cleanup.policy": "compact"}),
}
PIPELINE_TOPICS = [t for t in TOPICS if t != "bess-registry"]
PIPELINE_REGEX = "^(bess-telemetry|bess-telemetry-dlq|bess-events|bess-fr-1m|bess-health-state|bess-app-.*)$"
TABLES = ["bess_event_log", "bess_events_by_type", "freq_response_1m", "battery_health_state"]
BENCH_MODES = ["amo", "alo", "eos"]
MODE_NAMES = {"amo": "at-most-once", "alo": "at-least-once", "eos": "exactly-once"}

CRASH_SECONDS, CRASH_RATE = 1200, 500
CRASH_KILLS, CRASH_DOWNTIME_S, SINK_KILL_AT = [10, 28, 46], 3, 20
DEMO_SECONDS, DEMO_RATE = 1800, 1000
PERF_SECONDS = int(os.environ.get("PERF_SECONDS", 24000))
PERF_REPEATS = int(os.environ.get("PERF_REPEATS", 1))
PERF_CONFIGS = [("at_least_once", ""), ("at_least_once", "100"), ("exactly_once_v2", ""), ("exactly_once_v2", "1000")]
SEM_CRASH_N, SEM_WORK_US, SEM_KILLS = 60000, 300, [4, 9, 14]
SEM_TPUT_N, SEM_TPUT_REPEATS = 300000, 2
SEM_LAT_RATES, SEM_LAT_SECONDS = [25, 1000], 20
LIVE_SECONDS = int(os.environ.get("LIVE_SECONDS", 900))

def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

def run(args, check=True, timeout=None, env=None):
    res = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env=env, cwd=ROOT)
    out = (res.stdout or "") + (res.stderr or "")
    if check and res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {' '.join(args)}\n{out[-3000:]}")
    return out

def kafka_cli(tool, *args, check=True):
    return run(["docker", "exec", KAFKA, f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:19092", *args],
               check=check, timeout=120)

def cql(stmt):
    return run(["docker", "exec", CASS, "cqlsh", "-e", stmt], timeout=120)

def save_raw(name, text):
    RAW.mkdir(parents=True, exist_ok=True)
    (RAW / name).write_text(text)

def json_lines(text):
    out = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
    return out

def tool(cls, args, raw_name=None, timeout=1800):
    cmd = ["docker", "exec", TOOLS, "/app/run.sh", f"{PKG}.{cls}", *args.split()]
    out = run(cmd, timeout=timeout)
    if raw_name:
        save_raw(raw_name, "$ " + " ".join(cmd) + "\n\n" + out)
    summaries = [j for j in json_lines(out) if "summary" in j]
    if not summaries:
        raise RuntimeError(f"{cls} printed no summary:\n{out[-2000:]}")
    return summaries[-1]

def tool_bg(cls, args, log_name):
    shell = f"/app/run.sh {PKG}.{cls} {args} > /lab/results/raw/{log_name} 2>&1"
    run(["docker", "exec", "-d", TOOLS, "sh", "-c", shell])

def compose_up(service, **env):
    e = dict(os.environ)
    e.update({k: str(v) for k, v in env.items()})
    run(["docker", "compose", "up", "-d", "--no-deps", "--force-recreate", service], env=e, timeout=300)

def docker_logs(container):
    return run(["docker", "logs", container], check=False, timeout=60)

def running_count(container):
    return sum(1 for j in json_lines(docker_logs(container)) if j.get("event") == "state" and j.get("to") == "RUNNING")

def wait_running(container, at_least=1, timeout=240):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if running_count(container) >= at_least:
            return True
        time.sleep(0.5)
    log(f"WARNING: {container} did not reach RUNNING in {timeout}s")
    return False

def wait_healthy(container, timeout=600):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = run(["docker", "inspect", "-f", "{{.State.Health.Status}}", container], check=False).strip()
        if st == "healthy":
            return
        time.sleep(3)
    raise RuntimeError(f"{container} is not healthy after {timeout}s (docker compose up -d --build ?)")

def group_lag(group):
    out = kafka_cli("kafka-consumer-groups.sh", "--describe", "--group", group, check=False)
    lags = {}
    for line in out.splitlines():
        p = line.split()
        if len(p) >= 6 and p[0] == group and p[2].isdigit():
            lags[(p[1], int(p[2]))] = None if p[5] == "-" else int(p[5])
    return lags

def wait_quiet(group, strict_topics=(), timeout=420):
    deadline, prev, stable = time.time() + timeout, None, 0
    while time.time() < deadline:
        lags = group_lag(group)
        ok = bool(lags) and all(v is not None and (v == 0 if t in strict_topics else v <= 1)
                                for (t, _), v in lags.items())
        stable = stable + 1 if ok and lags == prev else 0
        prev = lags
        if stable >= 2:
            return True
        time.sleep(2)
    log(f"WARNING: group {group} not quiet after {timeout}s: {prev}")
    return False

def list_topics():
    return set(kafka_cli("kafka-topics.sh", "--list").split())

def create_topic(name, partitions, configs):
    args = ["--create", "--if-not-exists", "--topic", name, "--partitions", str(partitions), "--replication-factor", "1"]
    for k, v in configs.items():
        args += ["--config", f"{k}={v}"]
    kafka_cli("kafka-topics.sh", *args)

def delete_topics(regex, names_hint):
    kafka_cli("kafka-topics.sh", "--delete", "--if-exists", "--topic", regex, check=False)
    deadline = time.time() + 120
    while time.time() < deadline:
        left = [t for t in list_topics() if any(t == n or t.startswith(n) for n in names_hint)]
        if not left:
            return
        time.sleep(1)
    raise RuntimeError(f"topics not deleted: {left}")

def stop(*containers):
    run(["docker", "stop", "-t", "20", *containers], check=False, timeout=120)

def reset_pipeline():
    stop(STREAMS, SINK)
    delete_topics(PIPELINE_REGEX, PIPELINE_TOPICS + ["bess-app-"])
    for t in PIPELINE_TOPICS:
        create_topic(t, *TOPICS[t])
    for t in TABLES:
        cql(f"TRUNCATE {KS}.{t};")

def recreate_bench_topics():
    delete_topics("^bench-.*$", ["bench-"])
    for t in ["bench-in"] + [f"bench-out-{m}" for m in BENCH_MODES]:
        create_topic(t, 4, {})

def minute_floor_ms(t):
    return int(t // 60) * 60_000

def stamp():
    return time.strftime("%Y%m%d%H%M%S")

def write_csv(name, rows):
    if not rows:
        return
    keys = []
    for r in rows:
        keys += [k for k in r if k not in keys]
    with (RESULTS / name).open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    log(f"saved results/{name}")

def read_csv(name):
    path = RESULTS / name
    if not path.exists():
        return []
    with path.open() as f:
        return list(csv.DictReader(f))

def wait_file_contains(path, needle, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if path.exists() and needle in path.read_text(errors="ignore"):
            return True
        time.sleep(1)
    return False

def pgrep_tools(pattern):
    return run(["docker", "exec", TOOLS, "pgrep", "-f", pattern], check=False).strip() != ""

def stage_setup():
    for c in (KAFKA, CASS):
        wait_healthy(c)
    log("Kafka and Cassandra are healthy")
    for name, (parts, cfg) in TOPICS.items():
        create_topic(name, parts, cfg)
    run(["docker", "exec", CASS, "cqlsh", "-f", "/schema/bess_stream.cql"], timeout=180)
    res = tool("BessProducer", "registry", raw_name="producer_registry.txt")
    log(f"registry: {res}")
    save_raw("topics_describe.txt", kafka_cli("kafka-topics.sh", "--describe"))
    save_raw("describe_keyspace.cql", cql(f"DESCRIBE KEYSPACE {KS}"))

def pipeline_run(tag, guarantee, commit_ms, t0, seconds, rate, kills=(), sink_kill=None, reference=None):
    reset_pipeline()
    sfx = stamp()
    app_id, sink_group = f"bess-app-{tag}-{sfx}", f"bess-sink-{tag}-{sfx}"
    compose_up("sink", SINK_GROUP=sink_group)
    compose_up("streams", APP_ID=app_id, PROCESSING_GUARANTEE=guarantee, COMMIT_INTERVAL_MS=commit_ms)
    wait_running(STREAMS, 1)
    log(f"[{tag}] {guarantee} commit={commit_ms or 'default'} app_id={app_id}")
    plog = RAW / f"producer_{tag}.log"
    plog.unlink(missing_ok=True)
    tool_bg("BessProducer", f"dataset --t0 {t0} --seconds {seconds} --rate {rate}", plog.name)
    start = time.time()
    actions = sorted([(t, "streams") for t in kills] + ([(sink_kill, "sink")] if sink_kill else []))
    recoveries = []
    for at, what in actions:
        time.sleep(max(0.0, start + at - time.time()))
        if what == "streams":
            before = running_count(STREAMS)
            run(["docker", "kill", STREAMS])
            time.sleep(CRASH_DOWNTIME_S)
            t_restart = time.time()
            run(["docker", "start", STREAMS])
            wait_running(STREAMS, before + 1)
            rec = round(time.time() - t_restart, 1)
            recoveries.append({"run": tag, "kill_at_s": at, "downtime_s": CRASH_DOWNTIME_S, "recovery_to_running_s": rec})
            log(f"[{tag}] killed streams at t={at}s, RUNNING again {rec}s after restart")
        else:
            run(["docker", "kill", SINK])
            time.sleep(2)
            run(["docker", "start", SINK])
            log(f"[{tag}] killed and restarted the Cassandra sink at t={at}s")
    if not wait_file_contains(plog, '"summary":"dataset"', timeout=seconds * 25 / max(rate, 1) + 300):
        log(f"WARNING: producer of {tag} did not finish")
    prod = [j for j in json_lines(plog.read_text()) if j.get("summary") == "dataset"]
    wait_quiet(app_id, strict_topics=("bess-telemetry",))
    wait_quiet(sink_group)
    args = f"stream --tag {tag} --t0 {t0} --seconds {seconds} --cassandra"
    if reference:
        args += f" --reference {reference}"
    res = tool("Verifier", args, raw_name=f"verify_{tag}.txt")
    slog = docker_logs(STREAMS)
    save_raw(f"streams_{tag}.log", slog)
    restores = [j for j in json_lines(slog) if j.get("event") == "restore"]
    res.update({
        "run": tag, "guarantee": guarantee, "commit_interval_ms": commit_ms or "default", "kills": len(kills),
        "sink_kills": 1 if sink_kill else 0, "app_id": app_id,
        "input_records": prod[0]["records"] if prod else "", "input_valid": prod[0]["valid"] if prod else "",
        "input_invalid": prod[0]["invalid"] if prod else "",
        "restored_records": sum(j.get("records", 0) for j in restores),
        "restore_ms_max": max([j.get("ms", 0) for j in restores], default=0),
    })
    return res, recoveries

def stage_crash():
    t0 = minute_floor_ms(time.time() - CRASH_SECONDS - 600)
    rows, recov = [], []
    runs = [
        ("ref-eos", "exactly_once_v2", "", [], None, None),
        ("eos-kill", "exactly_once_v2", "", CRASH_KILLS, SINK_KILL_AT, "ref-eos"),
        ("alo-kill", "at_least_once", "", CRASH_KILLS, SINK_KILL_AT, "ref-eos"),
    ]
    for tag, g, c, kills, sk, ref in runs:
        res, rc = pipeline_run(tag, g, c, t0, CRASH_SECONDS, CRASH_RATE, kills, sk, ref)
        res.pop("events_by_type", None)
        rows.append(res)
        recov += rc
        write_csv("05_fault_tolerance.csv", rows)
    write_csv("05b_recovery.csv", recov)

def stage_semantics():
    crash_rows, tput_rows, lat_rows = [], [], []
    for m in BENCH_MODES:
        recreate_bench_topics()
        tool("BessProducer", f"bench-load --topic bench-in --count {SEM_CRASH_N}")
        group = f"bench-{m}-crash-{stamp()}"
        args = f"--mode {m} --in bench-in --out bench-out-{m} --group {group} --idle-exit-ms 8000 --work-us {SEM_WORK_US}"
        tool_bg("SemanticsBench", args, f"bench_crash_{m}_0.log")
        start = time.time()
        for i, at in enumerate(SEM_KILLS, 1):
            time.sleep(max(0.0, start + at - time.time()))
            run(["docker", "exec", TOOLS, "pkill", "-9", "-f", "SemanticsBench"], check=False)
            time.sleep(1)
            tool_bg("SemanticsBench", args, f"bench_crash_{m}_{i}.log")
        deadline = time.time() + 900
        time.sleep(3)
        while pgrep_tools("SemanticsBench") and time.time() < deadline:
            time.sleep(2)
        res = tool("Verifier", f"bench --topic bench-out-{m} --count {SEM_CRASH_N}", raw_name=f"verify_bench_{m}.txt")
        res.update({"semantics": MODE_NAMES[m], "mode": m, "kills": len(SEM_KILLS), "work_us_per_record": SEM_WORK_US})
        crash_rows.append(res)
        log(f"crash {m}: {res}")
        write_csv("06_semantics_crash.csv", crash_rows)
    for rep in range(1, SEM_TPUT_REPEATS + 1):
        for m in BENCH_MODES:
            recreate_bench_topics()
            tool("BessProducer", f"bench-load --topic bench-in --count {SEM_TPUT_N}")
            res = tool("SemanticsBench", f"--mode {m} --in bench-in --out bench-out-{m} --group bench-{m}-tput-{stamp()} "
                                         f"--idle-exit-ms 5000", raw_name=f"bench_tput_{m}_{rep}.txt")
            res.update({"semantics": MODE_NAMES[m], "repeat": rep})
            tput_rows.append(res)
            log(f"throughput {m} #{rep}: {res.get('rate')} rec/s")
            write_csv("07_semantics_throughput.csv", tput_rows)
    for m in BENCH_MODES:
        recreate_bench_topics()
        tool_bg("SemanticsBench", f"--mode {m} --in bench-in --out bench-out-{m} --group bench-{m}-lat-{stamp()} "
                                  f"--idle-exit-ms 600000", f"bench_lat_{m}.log")
        time.sleep(8)
        for rate in SEM_LAT_RATES:
            res = tool("LatencyProbe", f"--in bench-in --out bench-out-{m} --rate {rate} --seconds {SEM_LAT_SECONDS}",
                       raw_name=f"latency_{m}_{rate}.txt")
            res.update({"semantics": MODE_NAMES[m], "mode": m})
            lat_rows.append(res)
            log(f"latency {m} @{rate}/s: p50={res.get('p50_ms')} p99={res.get('p99_ms')} ms")
            write_csv("08_semantics_latency.csv", lat_rows)
        run(["docker", "exec", TOOLS, "pkill", "-f", "SemanticsBench"], check=False)
        time.sleep(2)

def stage_perf():
    rows = []
    for rep in range(1, PERF_REPEATS + 1):
        for guarantee, commit in PERF_CONFIGS:
            reset_pipeline()
            t0 = minute_floor_ms(time.time() - PERF_SECONDS - 3600)
            prod = tool("BessProducer", f"dataset --t0 {t0} --seconds {PERF_SECONDS} --rate 0")
            total = prod["records"]
            tag = f"perf-{guarantee}-{commit or 'default'}-{rep}"
            app_id = f"bess-app-{tag}-{stamp()}"
            compose_up("streams", APP_ID=app_id, PROCESSING_GUARANTEE=guarantee, COMMIT_INTERVAL_MS=commit)
            first_host = done_host = None
            stats = []
            deadline = time.time() + 1800
            while time.time() < deadline:
                stats = [j for j in json_lines(docker_logs(STREAMS)) if j.get("event") == "stats"]
                processed = stats[-1]["processed"] if stats else 0
                if processed > 0 and first_host is None:
                    first_host = time.time()
                if processed >= total:
                    done_host = time.time()
                    break
                time.sleep(1)
            wait_quiet(app_id, strict_topics=("bess-telemetry",), timeout=600)
            committed_host = time.time()
            active = [s for s in stats if s["processed"] > 0]
            steady = [s for s in active if s["processed"] < total]
            first = active[0] if active else None
            last_t = next((s["t"] for s in active if s["processed"] >= total), active[-1]["t"] if active else 0)
            proc_s = (last_t - first["t"]) / 1000 if first else 0
            steady_rate = ""
            if len(steady) >= 2 and steady[-1]["t"] > steady[0]["t"]:
                steady_rate = round((steady[-1]["processed"] - steady[0]["processed"]) /
                                    ((steady[-1]["t"] - steady[0]["t"]) / 1000), 1)
            lat = [s for s in active if "commit_latency_avg" in s]
            row = {
                "guarantee": guarantee, "commit_interval_ms": commit or ("30000 (default)" if guarantee == "at_least_once"
                                                                         else "100 (default)"),
                "repeat": rep, "records": total, "processing_s": round(proc_s, 1),
                "throughput_rec_s": round(total / proc_s, 1) if proc_s > 0 else "",
                "steady_rate_rec_s": steady_rate,
                "time_to_all_committed_s": round(committed_host - first_host, 1) if first_host else "",
                "commit_latency_avg_ms": lat[-1]["commit_latency_avg"] if lat else "",
                "commit_rate_per_s": lat[-1].get("commit_rate", "") if lat else "",
                "process_latency_avg_ms": lat[-1].get("process_latency_avg", "") if lat else "",
                "completed": done_host is not None,
            }
            rows.append(row)
            save_raw(f"streams_{tag}.log", docker_logs(STREAMS))
            log(f"perf {guarantee} commit={commit or 'default'}: {row['throughput_rec_s']} rec/s, "
                f"committed after {row['time_to_all_committed_s']} s")
            write_csv("09_streams_perf.csv", rows)
            stop(STREAMS)

def stage_demo():
    t0 = minute_floor_ms(time.time() - DEMO_SECONDS - 600)
    res, _ = pipeline_run("demo", "exactly_once_v2", "", t0, DEMO_SECONDS, DEMO_RATE)
    by_type = res.pop("events_by_type", {})
    write_csv("01_pipeline.csv", [res])
    write_csv("02_events_by_type.csv", [{"event_type": k, "events": v} for k, v in sorted(by_type.items())])
    kpi = tool("Verifier", f"summary --t0 {t0} --seconds {DEMO_SECONDS}", raw_name="summary_demo.txt")
    write_csv("03_fr_by_device.csv", kpi["devices"])
    (RESULTS / "demo_meta.json").write_text(json.dumps({"t0": t0, "seconds": DEMO_SECONDS, "app_id": res["app_id"]}))
    slog = docker_logs(STREAMS)
    if "=== TOPOLOGY ===" in slog:
        save_raw("topology.txt", slog.split("=== TOPOLOGY ===", 1)[1].split("=== END TOPOLOGY ===", 1)[0])
    save_raw("topics_after_demo.txt", kafka_cli("kafka-topics.sh", "--describe"))
    save_raw("dlq_sample.txt", kafka_cli("kafka-console-consumer.sh", "--topic", "bess-telemetry-dlq", "--from-beginning",
                                         "--max-messages", "5", "--timeout-ms", "15000", check=False))
    save_raw("events_sample.txt", kafka_cli("kafka-console-consumer.sh", "--topic", "bess-events", "--from-beginning",
                                            "--max-messages", "10", "--timeout-ms", "15000",
                                            "--isolation-level", "read_committed", check=False))
    samples = []
    for stmt in [f"SELECT bess_id, window_start, samples, regulation_accuracy_pct, responses, avg_response_ms, "
                 f"energy_throughput_kwh FROM {KS}.freq_response_1m WHERE bess_id='BESS_013' AND day='"
                 f"{time.strftime('%Y-%m-%d', time.gmtime(t0 / 1000))}' LIMIT 10;",
                 f"SELECT event_ts, event_type, rule, severity, value FROM {KS}.bess_event_log WHERE bess_id='BESS_017' "
                 f"AND day='{time.strftime('%Y-%m-%d', time.gmtime(t0 / 1000))}' LIMIT 15;",
                 f"SELECT bess_id, soh_pct, cycle_count, cycles_observed, responses, avg_response_ms, missed_responses, "
                 f"anomalies, events_applied FROM {KS}.battery_health_state;"]:
        samples.append("cqlsh> " + stmt + "\n" + cql(stmt))
    save_raw("cassandra_samples.txt", "\n".join(samples))

def stage_replay():
    meta = json.loads((RESULTS / "demo_meta.json").read_text())
    t0, seconds = meta["t0"], meta["seconds"]
    res = tool("Verifier", f"replay --t0 {t0} --seconds {seconds}", raw_name="replay_demo.txt")
    write_csv("04_replay.csv", res.pop("devices"))
    as_of = res.pop("as_of_example", {})
    write_csv("04b_replay_summary.csv", [res])
    save_raw("replay_as_of_example.json", json.dumps(as_of, indent=2, ensure_ascii=False))
    until = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0 / 1000 + seconds))
    mid = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0 / 1000 + seconds / 2))
    minutes = seconds // 60
    for name, path in [("api_fleet.json", f"/api/fleet?minutes={minutes}&until={until}"),
                       ("api_fr_BESS_013.json", f"/api/fr?bess_id=BESS_013&minutes={minutes}&until={until}"),
                       ("api_anomalies.json", f"/api/events?type=ANOMALY_DETECTED&minutes={minutes}&until={until}"),
                       ("api_replay_BESS_013_mid.json", f"/api/replay?bess_id=BESS_013&until={mid}"),
                       ("api_health.json", "/api/health")]:
        try:
            with urllib.request.urlopen(API + path, timeout=60) as r:
                save_raw(name, json.dumps(json.loads(r.read().decode()), indent=2, ensure_ascii=False))
        except Exception as e:
            log(f"WARNING: {path}: {e}")

def stage_live():
    if run(["docker", "inspect", "-f", "{{.State.Running}}", STREAMS], check=False).strip() != "true":
        reset_pipeline()
        compose_up("sink", SINK_GROUP=f"bess-sink-live-{stamp()}")
        compose_up("streams", APP_ID=f"bess-app-live-{stamp()}", PROCESSING_GUARANTEE="exactly_once_v2",
                   COMMIT_INTERVAL_MS="")
        wait_running(STREAMS, 1)
    run(["docker", "exec", TOOLS, "pkill", "-f", "BessProducer live"], check=False)
    tool_bg("BessProducer", f"live --seconds {LIVE_SECONDS}", "producer_live.log")
    log(f"live producer started for {LIVE_SECONDS}s (25 msg/s); dashboard: {API}/  "
        f"(the first 1-minute windows appear after ~70 s)")

def md_table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)

def num(v, default=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default

def stage_report():
    out = ["# Результати вимірювань — ЛР4, варіант 10 (BESS), підваріант A\n",
           "Kafka 3.9.1 (1 брокер, KRaft), Kafka Streams 3.9.1, Cassandra 4.1 (1 вузол), Docker. "
           "25 BESS × 1 вимір/с, tumbling-вікна 1 хв (grace 5 с, suppress до закриття вікна).\n"]

    p = read_csv("01_pipeline.csv")
    if p:
        r = p[0]
        out.append("## Таблиця 1 — Наскрізний прогін (exactly_once_v2, 30 хв часу подій)\n")
        out.append(md_table(["Показник", "Значення"], [
            ["Вхідних записів (валідних / некоректних → DLQ)", f"{r['input_records']} ({r['input_valid']} / {r['input_invalid']})"],
            ["Записів у DLQ", r["dlq_records"]],
            ["Хвилинних вікон: очікувано / отримано / дублікатів", f"{r['windows_expected']} / {r['fr_distinct_windows']} / {r['fr_duplicate_records']}"],
            ["Вимірювань у вікнах: очікувано / фактично", f"{r['samples_expected']} / {r['samples_observed']}"],
            ["Подій у сховищі подій (унікальних / дублікатів)", f"{r['events_distinct']} / {r['events_duplicate_records']}"],
            ["Cassandra: рядків freq_response_1m / вимірювань", f"{r.get('cassandra_fr_rows', '')} / {r.get('cassandra_samples', '')}"],
            ["Cassandra: рядків bess_event_log", r.get("cassandra_event_rows", "")],
        ]))
        out.append("")
    et = read_csv("02_events_by_type.csv")
    if et:
        out.append("## Таблиця 2 — Події Event Store за типами\n")
        out.append(md_table(["Тип події", "Кількість"], [[r["event_type"], r["events"]] for r in et]))
        out.append("")
    fr = read_csv("03_fr_by_device.csv")
    if fr:
        out.append("## Таблиця 3 — Frequency response performance по пристроях (з Cassandra)\n")
        out.append(md_table(["BESS", "Режим", "МВт", "Вікон", "Точність, %", "Част. подій", "Відгуків",
                             "Сер. відгук, мс", "Макс., мс", "Пропущено", "Аномалій", "Енергообіг, МВт·год",
                             "Циклів", "SoH, %"],
                            [[r["bess_id"], r["mode"], r["rated_mw"], r["windows"], r["regulation_accuracy_pct"],
                              r["freq_events"], r["responses"], r["avg_response_ms"], r["max_response_ms"],
                              r["missed_responses"], r["anomalies"], r["energy_throughput_mwh"], r["cycles_observed"],
                              r["soh_pct"]] for r in fr]))
        out.append("")
    rs = read_csv("04b_replay_summary.csv")
    rd = read_csv("04_replay.csv")
    if rs:
        r = rs[0]
        out.append("## Таблиця 4 — Replay (Event Sourcing): відтворення стану SoH з журналу подій\n")
        out.append(md_table(["Джерело replay", "Подій", "Час, мс", "Пристроїв, що збіглися з battery_health_state"], [
            ["Kafka bess-events (read_committed)", r["kafka_events_replayed"], r["kafka_replay_ms"],
             f"{r['devices_match_kafka_vs_stored']} / {len(rd)}"],
            ["Cassandra bess_event_log", r["cassandra_events_replayed"], r["cassandra_replay_ms"],
             f"{r['devices_match_cassandra_vs_stored']} / {len(rd)}"],
        ]))
        out.append(f"\nУзгодженість агрегатів і журналу: кількість RESPONSE_EXECUTED у bess_event_log = сума `responses` "
                   f"у freq_response_1m для {r['devices_responses_consistent']} / {len(rd)} пристроїв.\n")
    ft = read_csv("05_fault_tolerance.csv")
    if ft:
        out.append("## Таблиця 5 — Відмовостійкість: kill -9 Streams-додатку (3 рази) і sink (1 раз) під навантаженням\n")
        rows = []
        for r in ft:
            rows.append([r["run"], r["guarantee"], r["kills"], r["windows_expected"], r["fr_distinct_windows"],
                         r["fr_duplicate_records"], r["windows_missing"], r["samples_diff"], r["windows_wrong_count"],
                         r.get("windows_differ_from_reference", "—") or "—", r["events_duplicate_records"],
                         r.get("events_missing_vs_reference", "—") or "—",
                         int(num(r["fr_records_read_uncommitted"])) - int(num(r["fr_records_read_committed"])),
                         r.get("cassandra_fr_rows", ""), r.get("cassandra_windows_wrong_count", ""),
                         r.get("cassandra_health_events_applied", ""), r["restored_records"]])
        out.append(md_table(["Прогін", "Гарантія", "Kills", "Вікон очік.", "Вікон отрим.", "Дублі вікон",
                             "Втрачені вікна", "Δ вимірювань", "Вікон з хибним count", "Відмінних від еталону",
                             "Дублі подій", "Втрачені події", "Aborted записів (видно лише read_uncommitted)",
                             "Cassandra рядків", "Cassandra хибних", "SoH: застосовано подій", "Відновлено зі changelog"],
                            rows))
        rec = read_csv("05b_recovery.csv")
        if rec:
            out.append("\n### Час відновлення після kill -9 (від docker start до стану RUNNING)\n")
            out.append(md_table(["Прогін", "Kill на с", "Простій, с", "До RUNNING, с"],
                                [[r["run"], r["kill_at_s"], r["downtime_s"], r["recovery_to_running_s"]] for r in rec]))
        out.append("")
    sc = read_csv("06_semantics_crash.csv")
    if sc:
        out.append("## Таблиця 6 — Семантики доставки під збоями (consume-transform-produce, 3 × kill -9)\n")
        out.append(md_table(["Семантика", "Вхід", "Вихід (read_committed)", "Втрачено", "Дублікатів",
                             "Вихід (read_uncommitted)", "Дублікатів (read_uncommitted)"],
                            [[r["semantics"], r["input_records"], r["rc_output_records"], r["rc_missing"],
                              r["rc_duplicates"], r["ru_output_records"], r["ru_duplicates"]] for r in sc]))
        out.append("")
    st = read_csv("07_semantics_throughput.csv")
    if st:
        out.append("## Таблиця 7 — Пропускна здатність семантик (backlog 300 000 записів)\n")
        agg = {}
        for r in st:
            agg.setdefault(r["semantics"], []).append(num(r["rate"]))
        base = sum(agg.get("at-least-once", [0])) / max(len(agg.get("at-least-once", [1])), 1)
        rows = []
        for sem, vals in agg.items():
            avg = sum(vals) / len(vals)
            rows.append([sem, ", ".join(f"{v:,.0f}" for v in vals), f"{avg:,.0f}",
                         f"{100 * (avg / base - 1):+.1f}%" if base else ""])
        out.append(md_table(["Семантика", "Записів/с (повтори)", "Середнє", "Відносно at-least-once"], rows))
        out.append("")
    sl = read_csv("08_semantics_latency.csv")
    if sl:
        out.append("## Таблиця 8 — End-to-end latency (видимість для read_committed споживача)\n")
        out.append(md_table(["Семантика", "Навантаження, msg/s", "Отримано", "avg, мс", "p50", "p95", "p99", "max"],
                            [[r["semantics"], r["rate"], f"{r['received']} / {r['sent_measured']}", r.get("avg_ms", ""),
                              r.get("p50_ms", ""), r.get("p95_ms", ""), r.get("p99_ms", ""), r.get("max_ms", "")]
                             for r in sl]))
        out.append("")
    sp = read_csv("09_streams_perf.csv")
    if sp:
        out.append("## Таблиця 9 — Kafka Streams: at_least_once vs exactly_once_v2 (backlog, вся топологія)\n")
        base = next((num(r["throughput_rec_s"]) for r in sp if r["guarantee"] == "at_least_once"
                     and r["commit_interval_ms"].startswith("30000")), 0)
        out.append(md_table(["Гарантія", "commit.interval.ms", "Записів", "Обробка, с", "Записів/с", "Steady, зап./с",
                             "До коміту всього, с", "commit latency avg, мс", "Δ до ALO (30 с)"],
                            [[r["guarantee"], r["commit_interval_ms"], r["records"], r["processing_s"],
                              r["throughput_rec_s"], r["steady_rate_rec_s"], r["time_to_all_committed_s"],
                              r["commit_latency_avg_ms"],
                              f"{100 * (num(r['throughput_rec_s']) / base - 1):+.1f}%" if base else ""] for r in sp]))
        out.append("\nМетодичка оцінює ціну exactly-once у 20–30% пропускної здатності порівняно з at-least-once.\n")
    (RESULTS / "REPORT_TABLES.md").write_text("\n".join(out) + "\n")
    log("saved results/REPORT_TABLES.md")

STAGES = {
    "setup": stage_setup, "crash": stage_crash, "semantics": stage_semantics, "perf": stage_perf,
    "demo": stage_demo, "replay": stage_replay, "live": stage_live, "report": stage_report,
}
ORDER = ["setup", "crash", "semantics", "perf", "demo", "replay", "report"]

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
