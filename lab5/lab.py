#!/usr/bin/env python3
"""Lab 5, variant 10 (BESS), sub-variant A: monitoring orchestrator (runs on the host, Python 3.9+, stdlib only).

Monitors the running lab 4 stack (Kafka + Cassandra, compose project bess-lab4) and the BESS fleet exporter
with Prometheus + Grafana (compose project bess-lab5). Talks to Prometheus/Grafana/exporter over their HTTP
APIs and to Docker through `docker` / `docker compose`. Results go to results/*.csv, results/raw/ and
results/REPORT_TABLES.md.

Usage:
  python3 lab.py all          # jmx up check load scenarios infra soak analysis report (~75 min with the default window)
  python3 lab.py jmx          # lab 4 Kafka + Cassandra recreated with the JMX exporter javaagent (override file)
  python3 lab.py up           # lab 5: Prometheus, Grafana, BESS exporter, kafka-exporter (docker compose up -d --build)
  python3 lab.py check        # targets UP, rules loaded, key metrics present, Grafana datasource/dashboards/alert rules
  python3 lab.py load         # starts lab 4's live producer (25 msg/s) so Kafka/Cassandra have traffic (LIVE_SECONDS)
  python3 lab.py scenarios    # forces each sub-variant A alert, records inactive -> pending -> firing -> resolved
  python3 lab.py infra        # infra alerts: exporter down, Kafka consumer lag (+ Cassandra down if INFRA_PAUSE_CASSANDRA=1)
  python3 lab.py soak         # waits until the exporter has run for ANALYSIS_MINUTES since `up`
  python3 lab.py analysis     # task 7: PromQL analysis over the last ANALYSIS_MINUTES (default 60) -> CSV
  python3 lab.py report       # results/REPORT_TABLES.md

Every stage can be re-run on its own; `scenarios`/`infra` restore everything they change.
"""
import base64
import csv
import json
import math
import os
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
RAW = RESULTS / "raw"
LAB4 = ROOT.parent / "lab4"

PROM = os.environ.get("PROM_URL", "http://localhost:9090")
GRAFANA = os.environ.get("GRAFANA_URL", "http://localhost:3000")
EXPORTER = os.environ.get("EXPORTER_URL", "http://localhost:8000")
GRAFANA_AUTH = base64.b64encode(f"{os.environ.get('GRAFANA_USER', 'admin')}:{os.environ.get('GRAFANA_PASSWORD', 'admin')}"
                                .encode()).decode()
LAB4_NET = "bess-lab4_default"
KAFKA, CASS, STREAMS, SINK = "bess4-kafka", "bess4-cassandra", "bess4-streams", "bess4-sink"
EXPORTER_C = "bess5-exporter"
JAR = ROOT / "jmx" / "jmx_prometheus_javaagent.jar"
COMPOSE_JMX = ["docker", "compose", "-f", str(LAB4 / "docker-compose.yml"), "-f", str(ROOT / "docker-compose.lab4-jmx.yml")]

LIVE_SECONDS = int(os.environ.get("LIVE_SECONDS", 6600))
ANALYSIS_MINUTES = float(os.environ.get("ANALYSIS_MINUTES", 60))
LAG_GROUP = "bess5-lag-probe"
FR = "frequency_regulation"
FR_ONLY = 'and on (station) bess_mode{mode="frequency_regulation"} == 1'

SCENARIOS = [
    ("frequency", "freq_dip", {"seconds": 300, "offset": -0.15}, "BessFrequencyDeviation",
     "bess-freq-deviation", "BESS: відхилення частоти > ±0,1 Гц (10 с)", None, 10, 10),
    ("slow_response", "slow_response", {"seconds": 400, "factor": 4, "station": "BESS_003"}, "BessSlowResponse",
     "bess-slow-response", "BESS: повільний відгук > 100 мс", "BESS_003", 30, 30),
    ("soc_not_optimal", "soc_low", {"seconds": 400, "soc": 30, "station": "BESS_005"}, "BessSocNotOptimal",
     "bess-soc-not-optimal", "BESS: SOC не оптимальний (< 40 % або > 85 %)", "BESS_005", 60, 60),
    ("regulation_ineffective", "regulation_fail", {"seconds": 500, "station": "BESS_007"}, "BessRegulationIneffective",
     "bess-regulation-ineffective", "BESS: регулювання неефективне (score < 0,75)", "BESS_007", 60, 60),
]
SCENARIO_NAMES = {
    "frequency": "Відхилення частоти > ±0,1 Гц (10 с)",
    "slow_response": "Повільний відгук > 100 мс",
    "soc_not_optimal": "SOC не оптимальний (< 40 % або > 85 %)",
    "regulation_ineffective": "Регулювання неефективне (score < 0,75)",
    "exporter_down": "Експортер BESS недоступний",
    "kafka_consumer_lag": "Kafka consumer lag > 1000",
    "cassandra_down": "Вузол Cassandra недоступний",
}

def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

def run(args, check=True, timeout=None, env=None, cwd=None):
    res = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env=env, cwd=cwd or ROOT)
    out = (res.stdout or "") + (res.stderr or "")
    if check and res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {' '.join(args)}\n{out[-3000:]}")
    return out

def http(url, auth=False, data=None, method=None, timeout=15):
    req = urllib.request.Request(url, data=data, method=method)
    if auth:
        req.add_header("Authorization", "Basic " + GRAFANA_AUTH)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read()
    try:
        return json.loads(body or b"null")
    except ValueError:
        return body.decode(errors="replace")

def try_http(url, auth=False, default=None, **kw):
    try:
        return http(url, auth=auth, **kw)
    except (urllib.error.URLError, OSError, ValueError):
        return default

def prom_query(expr, t=None):
    q = {"query": expr}
    if t is not None:
        q["time"] = f"{t:.3f}"
    res = http(f"{PROM}/api/v1/query?" + urllib.parse.urlencode(q), timeout=60)
    return res["data"]["result"]

def prom_value(expr, t=None, default=None):
    try:
        r = prom_query(expr, t)
    except (urllib.error.URLError, OSError, KeyError, ValueError):
        return default
    if not r:
        return default
    v = float(r[0]["value"][1])
    return default if math.isnan(v) else v

def prom_by(expr, label, t=None):
    out = {}
    try:
        for s in prom_query(expr, t):
            v = float(s["value"][1])
            if not math.isnan(v):
                out[s["metric"].get(label, "")] = v
    except (urllib.error.URLError, OSError, KeyError, ValueError):
        pass
    return out

def prom_range(expr, start, end, step):
    q = {"query": expr, "start": f"{start:.3f}", "end": f"{end:.3f}", "step": f"{step}"}
    res = http(f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode(q), timeout=120)
    return res["data"]["result"]

def save_raw(name, obj):
    RAW.mkdir(parents=True, exist_ok=True)
    text = obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False, indent=1)
    (RAW / name).write_text(text, encoding="utf-8")

def write_csv(name, rows):
    if not rows:
        log(f"WARNING: nothing to write to results/{name}")
        return
    keys = []
    for r in rows:
        keys += [k for k in r if k not in keys]
    with (RESULTS / name).open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    log(f"saved results/{name}")

def read_csv(name):
    path = RESULTS / name
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return list(csv.DictReader(f))

def r3(v, nd=3):
    return "" if v is None or (isinstance(v, float) and math.isnan(v)) else round(v, nd)

def wait_http(url, what, timeout=180, auth=False):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if try_http(url, auth=auth) is not None:
            log(f"{what} is up ({url})")
            return True
        time.sleep(2)
    log(f"WARNING: {what} did not answer at {url} within {timeout}s")
    return False

def wait_healthy(container, timeout=600):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = run(["docker", "inspect", "-f", "{{.State.Health.Status}}", container], check=False).strip()
        if st == "healthy":
            return
        time.sleep(3)
    raise RuntimeError(f"{container} is not healthy after {timeout}s")

def container_running(name):
    return run(["docker", "inspect", "-f", "{{.State.Running}}", name], check=False).strip() == "true"

def kafka_cli(tool, *args, check=True, timeout=120):
    return run(["docker", "exec", KAFKA, f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:19092", *args],
               check=check, timeout=timeout)

def iso(t):
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t))

def prom_alerts():
    res = try_http(f"{PROM}/api/v1/alerts", default={})
    return (res or {}).get("data", {}).get("alerts", []) if isinstance(res, dict) else []

def grafana_alerts():
    res = try_http(f"{GRAFANA}/api/prometheus/grafana/api/v1/alerts", auth=True, default={})
    return (res or {}).get("data", {}).get("alerts", []) if isinstance(res, dict) else []

def norm_state(s):
    s = (s or "").lower()
    if s.startswith("firing") or s.startswith("alerting"):
        return "firing"
    if s.startswith("pending"):
        return "pending"
    return ""

def alert_state(alerts, labels, uid=None, title=None, name=None):
    best, value = "", None
    for a in alerts:
        lab = a.get("labels", {})
        if name is not None and lab.get("alertname") != name:
            continue
        if uid is not None and not (lab.get("__alert_rule_uid__") == uid or lab.get("alertname") == title):
            continue
        if any(lab.get(k) != v for k, v in labels.items()):
            continue
        st = norm_state(a.get("state"))
        if st == "firing" or (st == "pending" and best == ""):
            best, value = st, a.get("value")
    return best, value

def webhook_first(t0, title, labels):
    items = try_http(f"{EXPORTER}/grafana-webhook", default=[]) or []
    for it in items:
        lab = it.get("labels", {})
        if it.get("received", 0) >= t0 and it.get("status") == "firing" and lab.get("alertname") == title \
                and all(lab.get(k) == v for k, v in labels.items()):
            return it["received"] - t0
    return None

def measure(key, target, trigger, clear, prom_name, labels, g_uid=None, g_title=None, prom_for=None, g_for=None,
            timeout=300, resolve_timeout=240, use_webhook=True):
    deadline = time.time() + 120
    while time.time() < deadline and alert_state(prom_alerts(), labels, name=prom_name)[0]:
        time.sleep(2)
    already = alert_state(prom_alerts(), labels, name=prom_name)[0]
    if already:
        log(f"WARNING: {prom_name} {labels} is already {already} before the trigger")
    t0 = time.time()
    trigger()
    log(f"[{key}] triggered at {iso(t0)}; waiting for pending -> firing")
    p_pend = p_fire = g_pend = g_fire = hook = None
    p_val = g_val = None
    while time.time() - t0 < timeout:
        pa = prom_alerts()
        ps, pv = alert_state(pa, labels, name=prom_name)
        el = time.time() - t0
        if ps and p_pend is None:
            p_pend = el
            log(f"[{key}] Prometheus {prom_name}: {ps} after {el:.1f}s")
        if ps == "firing" and p_fire is None:
            p_fire, p_val = el, pv
            log(f"[{key}] Prometheus {prom_name}: firing after {el:.1f}s (value {pv})")
            save_raw(f"alerts_prometheus_{key}.json", pa)
        if g_uid:
            ga = grafana_alerts()
            gs, gv = alert_state(ga, labels, uid=g_uid, title=g_title)
            if gs and g_pend is None:
                g_pend = el
                log(f"[{key}] Grafana: {gs} after {el:.1f}s")
            if gs == "firing" and g_fire is None:
                g_fire, g_val = el, gv
                log(f"[{key}] Grafana: firing after {el:.1f}s")
                save_raw(f"alerts_grafana_{key}.json", ga)
            if use_webhook and g_fire is not None and hook is None:
                hook = webhook_first(t0, g_title, labels)
        if p_fire is not None and (not g_uid or (g_fire is not None and (hook is not None or not use_webhook
                                                                           or el > g_fire + 40))):
            break
        time.sleep(1)
    if p_fire is None:
        log(f"WARNING: [{key}] Prometheus alert {prom_name} did not fire within {timeout}s")
    t_clear = time.time()
    clear()
    p_res = g_res = None
    while time.time() - t_clear < resolve_timeout:
        el = time.time() - t_clear
        if p_res is None and not alert_state(prom_alerts(), labels, name=prom_name)[0]:
            p_res = el
        if g_uid and g_res is None and not alert_state(grafana_alerts(), labels, uid=g_uid, title=g_title)[0]:
            g_res = el
        if p_res is not None and (not g_uid or g_res is not None):
            break
        time.sleep(1)
    log(f"[{key}] cleared; resolved after {r3(p_res, 1)}s (Prometheus) / {r3(g_res, 1)}s (Grafana)")
    return {"scenario": key, "alert_prometheus": prom_name, "alert_grafana": g_title or "", "target": target or "мережа",
            "triggered_at": iso(t0), "prom_for_s": prom_for, "prom_pending_s": r3(p_pend, 1),
            "prom_firing_s": r3(p_fire, 1), "prom_value": p_val or "", "grafana_for_s": g_for or "",
            "grafana_pending_s": r3(g_pend, 1), "grafana_firing_s": r3(g_fire, 1), "grafana_value": g_val or "",
            "webhook_notification_s": r3(hook, 1), "held_s": r3(t_clear - t0, 1),
            "prom_resolved_after_clear_s": r3(p_res, 1), "grafana_resolved_after_clear_s": r3(g_res, 1),
            "already_active": already}

def stage_jmx():
    if not JAR.exists():
        log("JMX exporter jar is missing -> scripts/fetch_jmx_agent.sh")
        log(run(["sh", str(ROOT / "scripts" / "fetch_jmx_agent.sh")], timeout=300).strip())
    log("recreating lab 4 kafka + cassandra with the JMX exporter javaagent (docker-compose.lab4-jmx.yml)")
    log(run(COMPOSE_JMX + ["up", "-d", "kafka", "cassandra"], timeout=900).strip()[-1500:])
    for c in (KAFKA, CASS):
        wait_healthy(c)
    log("kafka and cassandra are healthy")
    for c in (STREAMS, SINK):
        if run(["docker", "inspect", c], check=False).strip().startswith("["):
            run(["docker", "restart", c], check=False, timeout=120)
            log(f"restarted {c}")
    for c in (KAFKA, CASS):
        ep = run(["docker", "inspect", "-f", "{{json .Config.Entrypoint}}", c], check=False).strip()
        log(f"{c} entrypoint: {ep[:220]}")
        if "javaagent" not in ep:
            log(f"WARNING: no javaagent in the {c} entrypoint - was docker-compose.lab4-jmx.yml applied?")

def stage_up():
    if not run(["docker", "network", "inspect", LAB4_NET], check=False).strip().startswith("["):
        raise RuntimeError(f"network {LAB4_NET} not found: start lab 4 first (cd ../lab4 && docker compose up -d)")
    log(run(["docker", "compose", "up", "-d", "--build"], timeout=900).strip()[-1500:])
    wait_http(f"{PROM}/-/ready", "Prometheus")
    wait_http(f"{GRAFANA}/api/health", "Grafana")
    wait_http(f"{EXPORTER}/health", "BESS exporter")
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "run_start.json").write_text(json.dumps({"start": time.time(), "start_iso": iso(time.time())}), encoding="utf-8")
    try:
        http(f"{PROM}/-/reload", data=b"", method="POST")
        log("Prometheus configuration reloaded")
    except (urllib.error.URLError, OSError) as e:
        log(f"WARNING: Prometheus reload failed: {e}")
    log(f"Prometheus: {PROM}   Grafana: {GRAFANA} (admin/admin)   exporter: {EXPORTER}/metrics")

def wait_first_scrapes(exprs, timeout=240):
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = try_http(f"{PROM}/api/v1/targets", default={}) or {}
        targets = res.get("data", {}).get("activeTargets", [])
        down = [t["labels"].get("job") for t in targets if t.get("health") != "up"]
        missing = [e for e in exprs if prom_value(e) is None]
        if targets and not down and not missing:
            return
        time.sleep(3)
    log(f"WARNING: after {timeout}s targets not up: {down}; metrics missing: {missing}")

def stage_check():
    RESULTS.mkdir(exist_ok=True)
    wait_first_scrapes(["count(bess_soc_percent)", "sum(bess_response_time_ms_count)", "cassandra_storage_load",
                        "kafka_controller_kafkacontroller_activecontrollercount", "kafka_consumergroup_lag"])
    targets = http(f"{PROM}/api/v1/targets")["data"]["activeTargets"]
    rows = [{"job": t["labels"].get("job"), "instance": t["labels"].get("instance"), "health": t.get("health"),
             "scrape_interval": t.get("scrapeInterval", ""), "scrape_duration_s": r3(t.get("lastScrapeDuration"), 4),
             "last_error": t.get("lastError", "")} for t in targets]
    for r in rows:
        log(f"target {r['job']:<15} {r['instance']:<22} {r['health']:<8} {r['last_error']}")
    write_csv("00_targets.csv", rows)

    groups = http(f"{PROM}/api/v1/rules")["data"]["groups"]
    rrows = [{"group": g["name"], "interval_s": g.get("interval"), "rule": r["name"], "type": r.get("type"),
              "health": r.get("health"), "state": r.get("state", ""), "duration_s": r.get("duration", ""),
              "query": r.get("query", "")} for g in groups for r in g["rules"]]
    log(f"Prometheus rules loaded: {len(rrows)} in {len(groups)} groups")
    write_csv("00_rules.csv", rrows)

    checks = [
        ("BESS: станцій", 'count(bess_soc_percent)'),
        ("BESS: станцій у режимі FR", 'count(bess_mode{mode="frequency_regulation"} == 1)'),
        ("BESS: спостережень часу відгуку", "sum(bess_response_time_ms_count)"),
        ("BESS: повідомлень, відправлених у Kafka", 'sum(bess_messages_sent_total{status="success"})'),
        ("BESS: помилок відправлення в Kafka", 'sum(bess_messages_sent_total{status="error"})'),
        ("Kafka: топіків у BrokerTopicMetrics", "count(kafka_server_brokertopicmetrics_messagesinpersec_total)"),
        ("Kafka: underreplicated partitions", "sum(kafka_server_replicamanager_underreplicatedpartitions)"),
        ("Kafka: active controller", "sum(kafka_controller_kafkacontroller_activecontrollercount)"),
        ("Kafka: TotalTimeMs series", "count(kafka_network_requestmetrics_totaltimems)"),
        ("Kafka: consumer groups з lag", "count(count by (consumergroup) (kafka_consumergroup_lag))"),
        ("Cassandra: ClientRequest latency series", "count(cassandra_clientrequest_latency_ms)"),
        ("Cassandra: table latency series", "count(cassandra_table_readlatency) + count(cassandra_table_writelatency)"),
        ("Cassandra: storage load, bytes", "sum(cassandra_storage_load)"),
        ("JVM heap series (kafka + cassandra)", 'count(jvm_memory_used_bytes{area="heap"})'),
        ("Prometheus: series in head", "prometheus_tsdb_head_series"),
    ]
    mrows = []
    for title, expr in checks:
        v = prom_value(expr)
        mrows.append({"check": title, "query": expr, "value": "" if v is None else r3(v, 1)})
        log(f"{'OK ' if v is not None else 'MISSING'} {title}: {v}")
    write_csv("00_metrics.csv", mrows)

    st = try_http(f"{EXPORTER}/scenarios", default={}) or {}
    srows = [{"station": k, **v} for k, v in st.get("stations", {}).items()]
    write_csv("00_stations.csv", srows)

    ds = try_http(f"{GRAFANA}/api/datasources/uid/prometheus/health", auth=True, default={}) or {}
    log(f"Grafana datasource health: {ds.get('status')} {ds.get('message', '')}")
    dash = try_http(f"{GRAFANA}/api/search?type=dash-db", auth=True, default=[]) or []
    log("Grafana dashboards: " + ", ".join(f"{d.get('title')} [{d.get('uid')}]" for d in dash))
    rules = try_http(f"{GRAFANA}/api/v1/provisioning/alert-rules", auth=True, default=[]) or []
    log(f"Grafana-managed alert rules: {len(rules)}: " + "; ".join(r.get("title", "") for r in rules))
    cps = try_http(f"{GRAFANA}/api/v1/provisioning/contact-points", auth=True, default=[]) or []
    log("Grafana contact points: " + ", ".join(c.get("name", "") for c in cps))
    save_raw("grafana_check.json", {"datasource_health": ds, "dashboards": dash, "alert_rules": rules, "contact_points": cps})

def stage_load():
    lab4 = LAB4 / "lab.py"
    if not lab4.exists():
        raise RuntimeError(f"{lab4} not found")
    env = dict(os.environ, LIVE_SECONDS=str(LIVE_SECONDS))
    log(run([sys.executable, str(lab4), "live"], env=env, timeout=600, cwd=LAB4).strip()[-1000:])
    log(f"lab 4 live producer runs for {LIVE_SECONDS}s (25 msg/s -> bess-telemetry)")

def exporter(path, **q):
    url = f"{EXPORTER}{path}" + ("?" + urllib.parse.urlencode(q) if q else "")
    return http(url)

def stage_scenarios():
    RESULTS.mkdir(exist_ok=True)
    exporter("/control", auto_events=0)
    log("natural events disabled for the measurements; waiting 60 s for a calm grid")
    time.sleep(60)
    rows = []
    try:
        for key, endpoint, params, prom_name, g_uid, g_title, station, p_for, g_for in SCENARIOS:
            labels = {"station": station} if station else {}
            rows.append(measure(
                key, station,
                trigger=lambda e=endpoint, p=params: exporter(f"/scenario/{e}", **p),
                clear=lambda e=endpoint, s=station: exporter("/scenario/clear", name=e, **({"station": s} if s else {})),
                prom_name=prom_name, labels=labels, g_uid=g_uid, g_title=g_title, prom_for=p_for, g_for=g_for,
                timeout=300))
            write_csv("01_alert_scenarios.csv", rows)
            time.sleep(10)
    finally:
        exporter("/scenario/clear")
        exporter("/control", auto_events=1)
        log("scenarios cleared, natural events enabled again")

def stage_infra():
    RESULTS.mkdir(exist_ok=True)
    rows = []
    rows.append(measure("exporter_down", EXPORTER_C,
                        trigger=lambda: run(["docker", "stop", EXPORTER_C], timeout=60),
                        clear=lambda: run(["docker", "start", EXPORTER_C], timeout=60),
                        prom_name="BessExporterDown", labels={"job": "bess-exporter"}, prom_for=30, timeout=150))
    write_csv("02_infra_alerts.csv", rows)
    wait_http(f"{EXPORTER}/health", "BESS exporter", timeout=60)

    rate = prom_value('sum(rate(kafka_server_brokertopicmetrics_messagesinpersec_total{topic="bess-telemetry"}[1m]))')
    if not rate or rate < 5:
        log(f"bess-telemetry gets {rate} msg/s -> starting the lab 4 live producer")
        stage_load()
        time.sleep(70)

    def lag_start():
        kafka_cli("kafka-console-consumer.sh", "--topic", "bess-telemetry", "--group", LAG_GROUP, "--max-messages", "5",
                  "--timeout-ms", "30000", "--consumer-property", "enable.auto.commit=true", check=False, timeout=90)

    def lag_stop():
        kafka_cli("kafka-consumer-groups.sh", "--delete", "--group", LAG_GROUP, check=False)

    lag_stop()
    rows.append(measure("kafka_consumer_lag", LAG_GROUP, trigger=lag_start, clear=lag_stop,
                        prom_name="KafkaConsumerLagHigh", labels={"consumergroup": LAG_GROUP},
                        g_uid="kafka-consumer-lag", g_title="Kafka: consumer lag > 1000 (1 хв)",
                        prom_for=60, g_for=60, timeout=360))
    write_csv("02_infra_alerts.csv", rows)

    if os.environ.get("INFRA_PAUSE_CASSANDRA") == "1":
        rows.append(measure("cassandra_down", CASS,
                            trigger=lambda: run(["docker", "pause", CASS], timeout=60),
                            clear=lambda: run(["docker", "unpause", CASS], timeout=60),
                            prom_name="CassandraNodeDown", labels={"job": "cassandra-jmx"}, prom_for=30, timeout=150))
        write_csv("02_infra_alerts.csv", rows)
    else:
        log("Cassandra pause test skipped (set INFRA_PAUSE_CASSANDRA=1 to run it)")

def series_by(result, label):
    out = {}
    for s in result:
        out[s["metric"].get(label, "")] = [(float(t), float(v)) for t, v in s["values"] if v not in ("NaN", "+Inf", "-Inf")]
    return out

def pct(values, q):
    if not values:
        return None
    v = sorted(values)
    k = (len(v) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)

def runs_over(points, cond, step):
    out, cur, prev_t = [], 0.0, None
    for t, v in points:
        if cond(v):
            if cur and prev_t is not None and t - prev_t <= step * 1.5:
                cur += step
            else:
                if cur:
                    out.append(cur)
                cur = float(step)
        elif cur:
            out.append(cur)
            cur = 0.0
        prev_t = t
    if cur:
        out.append(cur)
    return out

def run_start():
    path = RESULTS / "run_start.json"
    return json.loads(path.read_text(encoding="utf-8"))["start"] if path.exists() else 0.0

def stage_soak():
    until = run_start() + 30 + ANALYSIS_MINUTES * 60
    log(f"collecting data until {iso(until)} (window of {ANALYSIS_MINUTES:.0f} min since the start of the run)")
    while time.time() < until:
        time.sleep(min(60, max(1, until - time.time())))

def stage_analysis():
    RESULTS.mkdir(exist_ok=True)
    end = time.time()
    pst = prom_value('process_start_time_seconds{job="bess-exporter"}') or (end - ANALYSIS_MINUTES * 60)
    first = prom_value('min(min_over_time(timestamp(bess_exporter_ticks_total)[7d:1m]))')
    start = max(end - ANALYSIS_MINUTES * 60, (first or pst) + 30, run_start() + 30)
    span = int(end - start)
    if span < 120:
        raise RuntimeError(f"only {span}s of data in Prometheus - let the exporter run longer (>= 10 min recommended)")
    R = f"{span}s"
    step = max(1, math.ceil(span / 10000))
    log(f"analysis window {iso(start)} .. {iso(end)} ({span / 60:.1f} min), range step {step}s")
    meta = {"start": iso(start), "end": iso(end), "span_s": span, "step_s": step,
            "fcr_price_eur_per_mw_h": prom_value("max(bess_fcr_price_eur_per_mw_h)", end)}
    active = prom_value(f'sum(sum_over_time(up{{job="bess-exporter"}}[{R}]))', end) or span
    meta["active_s"] = int(min(active, span))
    log(f"exporter data covers {meta['active_s']} of {span} s")

    f = prom_range("avg(bess_grid_frequency_hz)", start, end, step)
    pts = [(float(t), float(v)) for t, v in f[0]["values"]] if f else []
    vals = [v for _, v in pts]
    dev = [abs(v - 50) for v in vals]
    exc = {"under": len(runs_over(pts, lambda v: v < 49.9, step)), "over": len(runs_over(pts, lambda v: v > 50.1, step))}
    long_runs = [d for d in runs_over(pts, lambda v: abs(v - 50) > 0.1, step) if d >= 10]
    frow = {"samples": len(vals), "mean_hz": r3(statistics.mean(vals), 4) if vals else "",
            "std_mhz": r3(statistics.pstdev(vals) * 1000, 2) if vals else "",
            "min_hz": r3(min(vals), 4) if vals else "", "max_hz": r3(max(vals), 4) if vals else "",
            "p01_hz": r3(pct(vals, 0.01), 4), "p99_hz": r3(pct(vals, 0.99), 4),
            "share_in_deadband_10mhz": r3(sum(d <= 0.01 for d in dev) / len(dev), 4) if dev else "",
            "share_within_50mhz": r3(sum(d <= 0.05 for d in dev) / len(dev), 4) if dev else "",
            "share_over_100mhz": r3(sum(d > 0.1 for d in dev) / len(dev), 4) if dev else "",
            "share_over_200mhz": r3(sum(d > 0.2 for d in dev) / len(dev), 4) if dev else "",
            "excursions_under": r3(exc.get("under", 0), 0), "excursions_over": r3(exc.get("over", 0), 0),
            "excursions_10s_plus": len(long_runs), "longest_excursion_s": r3(max(long_runs), 0) if long_runs else 0}
    write_csv("03_frequency.csv", [frow])
    hist = {}
    for v in vals:
        b = math.floor((v - 50) * 100) / 100
        hist[b] = hist.get(b, 0) + 1
    write_csv("03b_frequency_hist.csv", [{"bin_from_mhz": round(b * 1000), "bin_to_mhz": round(b * 1000) + 10,
                                          "samples": n, "share": r3(n / len(vals), 4)} for b, n in sorted(hist.items())])

    inc_b = f"increase(bess_response_time_ms_bucket[{R}])"
    cnt = prom_by(f"sum by (station) (increase(bess_response_time_ms_count[{R}]))", "station", end)
    sm = prom_by(f"sum by (station) (increase(bess_response_time_ms_sum[{R}]))", "station", end)
    le100 = prom_by(f'sum by (station) (increase(bess_response_time_ms_bucket{{le=~"100(\\\\.0)?"}}[{R}]))', "station", end)
    qs = {q: prom_by(f"histogram_quantile({q}, sum by (station, le) ({inc_b}))", "station", end)
          for q in (0.5, 0.9, 0.95, 0.99)}
    mx = prom_by(f"max_over_time(bess_response_time_last_ms[{R}])", "station", end)
    mn = prom_by(f"min_over_time(bess_response_time_last_ms[{R}])", "station", end)
    rows = []
    for st in sorted(cnt):
        n = cnt[st]
        if n <= 0:
            continue
        rows.append({"station": st, "responses": int(round(n)), "mean_ms": r3(sm.get(st, 0) / n, 1),
                     "p50_ms": r3(qs[0.5].get(st), 1), "p90_ms": r3(qs[0.9].get(st), 1),
                     "p95_ms": r3(qs[0.95].get(st), 1), "p99_ms": r3(qs[0.99].get(st), 1),
                     "min_sampled_ms": r3(mn.get(st), 1), "max_sampled_ms": r3(mx.get(st), 1),
                     "share_over_100ms": r3(1 - le100.get(st, n) / n, 4)})
    n_all = sum(cnt.values())
    if n_all:
        fq = {q: prom_value(f"histogram_quantile({q}, sum by (le) ({inc_b}))", end) for q in (0.5, 0.9, 0.95, 0.99)}
        rows.append({"station": "ФЛОТ", "responses": int(round(n_all)), "mean_ms": r3(sum(sm.values()) / n_all, 1),
                     "p50_ms": r3(fq[0.5], 1), "p90_ms": r3(fq[0.9], 1), "p95_ms": r3(fq[0.95], 1),
                     "p99_ms": r3(fq[0.99], 1), "min_sampled_ms": r3(min(mn.values()), 1) if mn else "",
                     "max_sampled_ms": r3(max(mx.values()), 1) if mx else "",
                     "share_over_100ms": r3(1 - sum(le100.values()) / n_all, 4)})
    write_csv("04_response_time.csv", rows)
    buckets = prom_by(f"sum by (le) ({inc_b})", "le", end)
    brows, prev = [], 0.0
    for le, c in sorted(buckets.items(), key=lambda kv: float(kv[0])):
        brows.append({"le_ms": le, "cumulative": int(round(c)), "in_bucket": int(round(c - prev)),
                      "share": r3((c - prev) / n_all, 4) if n_all else ""})
        prev = c
    write_csv("04b_response_buckets.csv", brows)

    fr = sorted(prom_by('bess_mode{mode="frequency_regulation"} == 1', "station", end))
    score_avg = prom_by(f"avg_over_time(bess_performance_score[{R}])", "station", end)
    score_min = prom_by(f"min_over_time(bess_performance_score[{R}])", "station", end)
    score_bad = prom_by(f"avg_over_time((bess_performance_score < bool 0.75)[{R}:5s])", "station", end)
    acc_avg = prom_by(f"avg_over_time(bess_regulation_accuracy_ratio[{R}])", "station", end)
    acc_p05 = prom_by(f"quantile_over_time(0.05, bess_regulation_accuracy_ratio[{R}])", "station", end)
    e_ch = prom_by(f'increase(bess_energy_mwh_total{{direction="charge"}}[{R}])', "station", end)
    e_dis = prom_by(f'increase(bess_energy_mwh_total{{direction="discharge"}}[{R}])', "station", end)
    regcap = prom_by("bess_regulation_capacity_mw", "station", end)
    rated = prom_by("bess_rated_power_mw", "station", end)
    prow = []
    for st in fr:
        prow.append({"station": st, "rated_mw": r3(rated.get(st), 0), "regulation_mw": r3(regcap.get(st), 1),
                     "score_avg": r3(score_avg.get(st)), "score_min": r3(score_min.get(st)),
                     "time_score_below_0_75": r3(score_bad.get(st), 4), "accuracy_avg": r3(acc_avg.get(st), 4),
                     "accuracy_p05": r3(acc_p05.get(st), 4), "charged_mwh": r3(e_ch.get(st), 3),
                     "discharged_mwh": r3(e_dis.get(st), 3)})
    if prow:
        prow.append({"station": "ФЛОТ (середнє)", "rated_mw": r3(sum(rated.get(s, 0) for s in fr), 0),
                     "regulation_mw": r3(sum(regcap.get(s, 0) for s in fr), 1),
                     "score_avg": r3(statistics.mean(score_avg.get(s, 0) for s in fr)),
                     "score_min": r3(min(score_min.get(s, 1) for s in fr)),
                     "time_score_below_0_75": r3(statistics.mean(score_bad.get(s, 0) for s in fr), 4),
                     "accuracy_avg": r3(statistics.mean(acc_avg.get(s, 0) for s in fr), 4),
                     "accuracy_p05": r3(min(acc_p05.get(s, 1) for s in fr), 4),
                     "charged_mwh": r3(sum(e_ch.get(s, 0) for s in fr), 3),
                     "discharged_mwh": r3(sum(e_dis.get(s, 0) for s in fr), 3)})
    write_csv("05_regulation.csv", prow)
    pw = prom_range(f"sum(bess_power_mw {FR_ONLY})", start, end, step)
    corr = None
    if pw and pts:
        pmap = {float(t): float(v) for t, v in pw[0]["values"]}
        pairs = [(v - 50, pmap[t]) for t, v in pts if t in pmap]
        if len(pairs) > 10:
            xs, ys = zip(*pairs)
            mx_, my_ = statistics.mean(xs), statistics.mean(ys)
            cov = sum((x - mx_) * (y - my_) for x, y in pairs)
            den = math.sqrt(sum((x - mx_) ** 2 for x in xs) * sum((y - my_) ** 2 for y in ys))
            corr = cov / den if den else None
    meta["corr_df_fleet_power"] = r3(corr, 4)

    price = meta["fcr_price_eur_per_mw_h"] or 15.0
    rev = prom_by(f"increase(bess_regulation_revenue_eur_total[{R}])", "station", end)
    hours = meta["active_s"] / 3600.0
    vrows = []
    for st in fr:
        r = rev.get(st, 0.0)
        cap = regcap.get(st, 0.0)
        potential = cap * price * hours
        vrows.append({"station": st, "regulation_mw": r3(cap, 1), "revenue_eur": r3(r, 2),
                      "potential_eur": r3(potential, 2), "realised_share": r3(r / potential, 4) if potential else "",
                      "eur_per_day": r3(r / hours * 24, 0), "eur_per_year": r3(r / hours * 24 * 365, 0),
                      "eur_per_mw_day": r3(r / hours * 24 / cap, 1) if cap else ""})
    if vrows:
        tot, pot = sum(rev.get(s, 0) for s in fr), sum(regcap.get(s, 0) for s in fr) * price * hours
        vrows.append({"station": "ФЛОТ", "regulation_mw": r3(sum(regcap.get(s, 0) for s in fr), 1),
                      "revenue_eur": r3(tot, 2), "potential_eur": r3(pot, 2),
                      "realised_share": r3(tot / pot, 4) if pot else "", "eur_per_day": r3(tot / hours * 24, 0),
                      "eur_per_year": r3(tot / hours * 24 * 365, 0),
                      "eur_per_mw_day": r3(tot / hours * 24 / (pot / price / hours), 1) if pot else ""})
    write_csv("06_revenue.csv", vrows)

    sstep = max(5, math.ceil(span / 5000))
    soc = series_by(prom_range(f"bess_soc_percent {FR_ONLY}", start, end, sstep), "station")
    acc = series_by(prom_range(f"bess_regulation_accuracy_ratio {FR_ONLY}", start, end, sstep), "station")
    scr = series_by(prom_range(f"bess_performance_score {FR_ONLY}", start, end, sstep), "station")
    bins = {}
    for st, spts in soc.items():
        amap, smap = dict(acc.get(st, [])), dict(scr.get(st, []))
        for t, v in spts:
            if t not in amap or t not in smap:
                continue
            b = min(9, int(v // 10))
            d = bins.setdefault(b, {"n": 0, "acc": 0.0, "score": 0.0, "bad": 0, "acc_low": 0})
            d["n"] += 1
            d["acc"] += amap[t]
            d["score"] += smap[t]
            d["bad"] += smap[t] < 0.75
            d["acc_low"] += amap[t] < 0.9
    srows = []
    for b in range(10):
        d = bins.get(b)
        if not d:
            srows.append({"soc_from": b * 10, "soc_to": b * 10 + 10, "samples": 0})
            continue
        srows.append({"soc_from": b * 10, "soc_to": b * 10 + 10, "samples": d["n"],
                      "accuracy_avg": r3(d["acc"] / d["n"], 4), "score_avg": r3(d["score"] / d["n"], 4),
                      "share_score_below_0_75": r3(d["bad"] / d["n"], 4),
                      "share_accuracy_below_0_9": r3(d["acc_low"] / d["n"], 4)})
    write_csv("07_soc_bins.csv", srows)
    good = [r for r in srows if r.get("samples", 0) >= 20 and r.get("score_avg") != ""]
    if good:
        best = max(r["score_avg"] for r in good)
        ok = [r for r in good if r["score_avg"] >= best - 0.02]
        meta["soc_optimal_from"], meta["soc_optimal_to"] = min(r["soc_from"] for r in ok), max(r["soc_to"] for r in ok)
        meta["soc_best_bin_score"] = best
    tin = prom_by(f"avg_over_time(((bess_soc_percent >= bool 40) * (bess_soc_percent <= bool 85))[{R}:5s])", "station", end)
    smin = prom_by(f"min_over_time(bess_soc_percent[{R}])", "station", end)
    smax = prom_by(f"max_over_time(bess_soc_percent[{R}])", "station", end)
    savg = prom_by(f"avg_over_time(bess_soc_percent[{R}])", "station", end)
    write_csv("07b_soc_time_in_range.csv", [
        {"station": st, "soc_min": r3(smin.get(st), 1), "soc_avg": r3(savg.get(st), 1), "soc_max": r3(smax.get(st), 1),
         "time_in_40_85": r3(tin.get(st), 4), "score_avg": r3(score_avg.get(st))} for st in fr])

    win = f"{min(span, 3600)}s"
    examples = [
        ("Середня потужність по всіх станціях, МВт", "avg(bess_power_mw)"),
        ("Сумарна регулювальна потужність, МВт", "sum(bess_regulation_capacity_mw)"),
        ("Максимальне відхилення частоти за останню годину, Гц", f"max_over_time(abs(avg(bess_grid_frequency_hz) - 50)[{win}:1s])"),
        ("Максимальна температура за останню годину, °C", f"max(max_over_time(bess_temperature_celsius[{win}]))"),
        ("Кількість відгуків на регулювання за 5 хв", "sum(increase(bess_response_time_ms_count[5m]))"),
        ("Станція з найвищим performance score", "topk(1, bess_performance_score)"),
        ("Станція з найповільнішим відгуком (p95 за 5 хв), мс",
         "topk(1, histogram_quantile(0.95, sum by (station, le) (rate(bess_response_time_ms_bucket[5m]))))"),
        ("Чи є зараз відхилення частоти > 0,1 Гц", "abs(avg(bess_grid_frequency_hz) - 50) > 0.1"),
        ("Станції з SOC поза 40–85 %", "bess_soc_percent < 40 or bess_soc_percent > 85"),
        ("Дохід від регулювання за останню годину, EUR", f"sum(increase(bess_regulation_revenue_eur_total[{win}]))"),
        ("BESS → Kafka: відправлено повідомлень за секунду", 'sum(rate(bess_messages_sent_total{status="success"}[5m]))'),
        ("BESS → Kafka: успішних повідомлень за 5 хв", 'sum(increase(bess_messages_sent_total{status="success"}[5m]))'),
        ("Kafka: повідомлень за секунду (rate 5 хв)", "sum(rate(kafka_server_brokertopicmetrics_messagesinpersec_total[5m]))"),
        ("Kafka: максимальний consumer lag", "max(kafka_consumergroup_lag)"),
        ("Kafka: under-replicated partitions", "sum(kafka_server_replicamanager_underreplicatedpartitions)"),
        ("Cassandra: p99 читання, мс", 'max(cassandra_clientrequest_latency_ms{operation="Read", percentile="p99"})'),
        ("Cassandra: p99 запису, мс", 'max(cassandra_clientrequest_latency_ms{operation="Write", percentile="p99"})'),
        ("Cassandra: дані на диску, байт", "sum(cassandra_storage_load)"),
    ]
    erows = []
    for title, expr in examples:
        try:
            res = prom_query(expr, end)
            parts = []
            for s in res[:6]:
                lab = ",".join(f"{k}={v}" for k, v in s["metric"].items() if k in ("station", "consumergroup", "topic"))
                parts.append(f"{lab + ': ' if lab else ''}{float(s['value'][1]):.4g}")
            text = "; ".join(parts) + (f" (+{len(res) - 6})" if len(res) > 6 else "") if res else "порожньо (умова не виконується)"
        except (urllib.error.URLError, OSError, KeyError, ValueError) as e:
            text = f"помилка: {e}"
        erows.append({"question": title, "promql": expr, "result": text})
    write_csv("08_promql_examples.csv", erows)

    sub = f"[{R}:15s]"
    infra = [
        ("Kafka: повідомлень/с (усі топіки)", "sum(rate(kafka_server_brokertopicmetrics_messagesinpersec_total[1m]))", "msg/s"),
        ("Kafka: вхідний трафік", "sum(rate(kafka_server_brokertopicmetrics_bytesinpersec_total[1m]))", "B/s"),
        ("Kafka: Produce p99", 'max(kafka_network_requestmetrics_totaltimems{request="Produce", percentile="p99"})', "мс"),
        ("Kafka: EndTxn p99", 'max(kafka_network_requestmetrics_totaltimems{request="EndTxn", percentile="p99"})', "мс"),
        ("Kafka: consumer lag (сума по групах)", "sum(kafka_consumergroup_lag)", "повідомлень"),
        ("Kafka: under-replicated partitions", "sum(kafka_server_replicamanager_underreplicatedpartitions)", ""),
        ("Cassandra: записів/с", 'sum(rate(cassandra_clientrequest_requests_total{operation="Write"}[1m]))', "запитів/с"),
        ("Cassandra: читань/с", 'sum(rate(cassandra_clientrequest_requests_total{operation="Read"}[1m]))', "запитів/с"),
        ("Cassandra: Write p99", 'max(cassandra_clientrequest_latency_ms{operation="Write", percentile="p99"})', "мс"),
        ("Cassandra: Read p99", 'max(cassandra_clientrequest_latency_ms{operation="Read", percentile="p99"})', "мс"),
        ("Cassandra: компакцій у черзі", "sum(cassandra_compaction_pendingtasks)", ""),
        ("Cassandra: дані на диску", "sum(cassandra_storage_load) / 1048576", "МіБ"),
        ("Kafka JVM heap used", 'sum(jvm_memory_used_bytes{area="heap", job="kafka-jmx"}) / 1048576', "МіБ"),
        ("Cassandra JVM heap used", 'sum(jvm_memory_used_bytes{area="heap", job="cassandra-jmx"}) / 1048576', "МіБ"),
        ("BESS exporter: тривалість scrape", 'max(scrape_duration_seconds{job="bess-exporter"}) * 1000', "мс"),
        ("Cassandra JMX: тривалість scrape", 'max(scrape_duration_seconds{job="cassandra-jmx"}) * 1000', "мс"),
        ("Prometheus: активних серій", "prometheus_tsdb_head_series", ""),
    ]
    irows = []
    for title, expr, unit in infra:
        irows.append({"metric": title, "unit": unit, "avg": r3(prom_value(f"avg_over_time(({expr}){sub})", end), 2),
                      "max": r3(prom_value(f"max_over_time(({expr}){sub})", end), 2), "promql": expr})
    write_csv("09_infra.csv", irows)
    (RESULTS / "analysis_meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf-8")
    log(f"analysis meta: {meta}")

def md_table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c).replace("|", "\\|") for c in r) + " |" for r in rows]
    return "\n".join(lines)

def num(v, default=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default

def fmt_pct(v):
    return f"{100 * num(v):.1f} %" if v not in ("", None) else ""

def stage_report():
    meta = {}
    if (RESULTS / "analysis_meta.json").exists():
        meta = json.loads((RESULTS / "analysis_meta.json").read_text(encoding="utf-8"))
    out = ["# Результати — ЛР5, варіант 10 (BESS), підваріант А «Frequency regulation»\n",
           "Prometheus 3.5 + Grafana 12.1, BESS-експортер (20 станцій, 1 такт/с), JMX exporter для Kafka 3.9.1 "
           "і Cassandra 4.1 зі стеку ЛР4, kafka-exporter для consumer lag.\n"]
    if meta:
        out.append(f"Вікно аналізу: {meta.get('start')} — {meta.get('end')} ({num(meta.get('span_s')) / 60:.1f} хв). "
                   f"Ціна регулювальної потужності (припущення): {meta.get('fcr_price_eur_per_mw_h')} EUR/МВт/год.\n")

    t = read_csv("00_targets.csv")
    if t:
        out.append("## Таблиця 1 — Цілі збору метрик (Prometheus targets)\n")
        out.append(md_table(["Job", "Ціль", "Стан", "Інтервал", "Тривалість scrape, с", "Помилка"],
                            [[r["job"], r["instance"], r["health"], r["scrape_interval"], r["scrape_duration_s"],
                              r["last_error"]] for r in t]))
        out.append("")
    m = read_csv("00_metrics.csv")
    if m:
        out.append("## Таблиця 2 — Наявність ключових метрик\n")
        out.append(md_table(["Перевірка", "PromQL", "Значення"], [[r["check"], f"`{r['query']}`", r["value"]] for r in m]))
        out.append("")

    sc = read_csv("01_alert_scenarios.csv") + read_csv("02_infra_alerts.csv")
    if sc:
        out.append("## Таблиця 3 — Сценарії алертів: inactive → pending → firing → resolved\n")
        out.append("Час — секунди від моменту запуску сценарію; «знято через» — після скасування сценарію.\n")
        out.append(md_table(
            ["Сценарій", "Ціль", "Prometheus for", "Prom pending", "Prom firing", "Grafana for", "Grafana pending",
             "Grafana firing", "Webhook", "Знято через (Prom / Grafana)"],
            [[SCENARIO_NAMES.get(r["scenario"], r["scenario"]), r["target"], r["prom_for_s"], r["prom_pending_s"],
              r["prom_firing_s"], r["grafana_for_s"], r["grafana_pending_s"], r["grafana_firing_s"],
              r["webhook_notification_s"], f"{r['prom_resolved_after_clear_s']} / {r['grafana_resolved_after_clear_s']}"]
             for r in sc]))
        out.append("\nPrometheus оцінює групу BESS кожні 2 с (інфраструктурну — 5 с), Grafana — кожні 10 с, тому в Grafana "
                   "перехід у firing настає пізніше: pending фіксується на першій оцінці після виконання умови, firing — "
                   "на першій оцінці, коли умова тримається не менше `for`.\n")

    f = read_csv("03_frequency.csv")
    if f:
        r = f[0]
        out.append("## Таблиця 4 — Частота мережі\n")
        out.append(md_table(["Показник", "Значення"], [
            ["Вибірок", r["samples"]], ["Середня частота, Гц", r["mean_hz"]], ["σ, мГц", r["std_mhz"]],
            ["Мінімум / максимум, Гц", f"{r['min_hz']} / {r['max_hz']}"], ["P1 / P99, Гц", f"{r['p01_hz']} / {r['p99_hz']}"],
            ["Частка часу в зоні нечутливості ±10 мГц", fmt_pct(r["share_in_deadband_10mhz"])],
            ["Частка часу в межах ±50 мГц", fmt_pct(r["share_within_50mhz"])],
            ["Частка часу з |Δf| > 0,1 Гц", fmt_pct(r["share_over_100mhz"])],
            ["Частка часу з |Δf| > 0,2 Гц", fmt_pct(r["share_over_200mhz"])],
            ["Виходів за ±0,1 Гц (вниз / вгору)", f"{r['excursions_under']} / {r['excursions_over']}"],
            ["З них тривалістю ≥ 10 с (умова алерту)", r["excursions_10s_plus"]],
            ["Найдовший вихід, с", r["longest_excursion_s"]],
            ["Кореляція Δf і потужності FR-флоту", meta.get("corr_df_fleet_power", "")]]))
        out.append("\nКореляція близька до +1 означає, що флот заряджається при f > 50 Гц і розряджається при f < 50 Гц "
                   "(знак потужності: + заряд / − розряд).\n")

    rt = read_csv("04_response_time.csv")
    if rt:
        out.append("## Таблиця 5 — Статистика часу відгуку (мс)\n")
        out.append(md_table(["Станція", "Відгуків", "Середнє", "p50", "p90", "p95", "p99", "Мін", "Макс", "> 100 мс"],
                            [[r["station"], r["responses"], r["mean_ms"], r["p50_ms"], r["p90_ms"], r["p95_ms"],
                              r["p99_ms"], r["min_sampled_ms"], r["max_sampled_ms"], fmt_pct(r["share_over_100ms"])]
                             for r in rt]))
        out.append("\nПроцентилі — `histogram_quantile` по `increase(bess_response_time_ms_bucket[вікно])` (лінійна "
                   "інтерполяція всередині бакета); мін/макс — з gauge `bess_response_time_last_ms` (вибірка раз на секунду).\n")

    pr = read_csv("05_regulation.csv")
    if pr:
        out.append("## Таблиця 6 — Ефективність регулювання (regulation performance)\n")
        out.append(md_table(["Станція", "P ном., МВт", "P рег., МВт", "Score сер.", "Score мін.", "Час score < 0,75",
                             "Точність сер.", "Точність P5", "Заряд, МВт·год", "Розряд, МВт·год"],
                            [[r["station"], r["rated_mw"], r["regulation_mw"], r["score_avg"], r["score_min"],
                              fmt_pct(r["time_score_below_0_75"]), r["accuracy_avg"], r["accuracy_p05"],
                              r["charged_mwh"], r["discharged_mwh"]] for r in pr]))
        out.append("")

    rv = read_csv("06_revenue.csv")
    if rv:
        out.append("## Таблиця 7 — Дохід від регулювання частоти\n")
        out.append(md_table(["Станція", "P рег., МВт", "Дохід за вікно, EUR", "Максимум, EUR", "Реалізовано",
                             "EUR/добу", "EUR/рік", "EUR/МВт/добу"],
                            [[r["station"], r["regulation_mw"], r["revenue_eur"], r["potential_eur"],
                              fmt_pct(r["realised_share"]), r["eur_per_day"], r["eur_per_year"], r["eur_per_mw_day"]]
                             for r in rv]))
        out.append("\nМодель оплати (припущення): регулювальна потужність × ціна × performance score; при score < 0,4 "
                   "оплата за такт не нараховується. «Максимум» — оплата при score = 1. Добові/річні значення — "
                   f"лінійна екстраполяція фактичного часу роботи експортера ({meta.get('active_s', '?')} с).\n")

    sb = read_csv("07_soc_bins.csv")
    if sb:
        out.append("## Таблиця 8 — Якість регулювання залежно від SOC (оптимальний діапазон SOC)\n")
        out.append(md_table(["SOC, %", "Вибірок", "Точність сер.", "Score сер.", "Частка score < 0,75",
                             "Частка точності < 0,9"],
                            [[f"{r['soc_from']}–{r['soc_to']}", r["samples"], r.get("accuracy_avg", ""),
                              r.get("score_avg", ""), fmt_pct(r.get("share_score_below_0_75")),
                              fmt_pct(r.get("share_accuracy_below_0_9"))] for r in sb]))
        if meta.get("soc_optimal_from") is not None:
            out.append(f"\nЗа даними вікна найкращий score ({meta.get('soc_best_bin_score')}) і близькі до нього "
                       f"(≤ 0,02 нижче) — у діапазоні SOC **{meta['soc_optimal_from']}–{meta['soc_optimal_to']} %**. "
                       "Модель BMS обмежує потужність розряду при SOC < 40 % і заряду при SOC > 85 %, тому симетричний "
                       "резерв ±P_рег гарантується лише в діапазоні 40–85 % (поріг алерту «SOC не оптимальний»).\n")
        tir = read_csv("07b_soc_time_in_range.csv")
        if tir:
            out.append(md_table(["Станція", "SOC мін", "SOC сер.", "SOC макс", "Час у 40–85 %", "Score сер."],
                                [[r["station"], r["soc_min"], r["soc_avg"], r["soc_max"], fmt_pct(r["time_in_40_85"]),
                                  r["score_avg"]] for r in tir]))
            out.append("")

    ex = read_csv("08_promql_examples.csv")
    if ex:
        out.append("## Таблиця 9 — PromQL-запити (завдання 7)\n")
        out.append(md_table(["Питання", "PromQL", "Результат"], [[r["question"], f"`{r['promql']}`", r["result"]] for r in ex]))
        out.append("")
    inf = read_csv("09_infra.csv")
    if inf:
        out.append("## Таблиця 10 — Інфраструктура ЛР4 за вікно аналізу\n")
        out.append(md_table(["Метрика", "Од.", "Середнє", "Максимум"], [[r["metric"], r["unit"], r["avg"], r["max"]] for r in inf]))
        out.append("")
    (RESULTS / "REPORT_TABLES.md").write_text("\n".join(out) + "\n", encoding="utf-8")
    log("saved results/REPORT_TABLES.md")

STAGES = {
    "jmx": stage_jmx, "up": stage_up, "check": stage_check, "load": stage_load, "scenarios": stage_scenarios,
    "infra": stage_infra, "soak": stage_soak, "analysis": stage_analysis, "report": stage_report,
}
ORDER = ["jmx", "up", "check", "load", "scenarios", "infra", "soak", "analysis", "report"]

def main():
    RAW.mkdir(parents=True, exist_ok=True)
    names = sys.argv[1:] or ["all"]
    if names == ["all"]:
        names = ORDER
    for name in names:
        if name not in STAGES:
            sys.exit(__doc__)
        log(f"=== {name} ===")
        t0 = time.time()
        STAGES[name]()
        log(f"=== {name} done in {time.time() - t0:.0f}s ===")

if __name__ == "__main__":
    main()
