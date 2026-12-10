#!/usr/bin/env python3
import json
import math
import os
import queue
import random
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import prometheus_client
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

try:
    prometheus_client.disable_created_metrics()
except AttributeError:
    pass

PORT = int(os.environ.get("PORT", 8000))
SEED = int(os.environ.get("SEED", 42))
N_STATIONS = int(os.environ.get("STATIONS", 20))
TICK = float(os.environ.get("TICK_SECONDS", 1.0))
FCR_PRICE = float(os.environ.get("FCR_PRICE_EUR_PER_MW_H", 15.0))
AUTO_EVENTS = os.environ.get("AUTO_EVENTS", "1") not in ("0", "false", "no")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "bess5-telemetry")
UTC_OFFSET = float(os.environ.get("UTC_OFFSET_HOURS", 2))

F_NOM = 50.0
DEADBAND_HZ = 0.01
FULL_ACTIVATION_HZ = 0.2
REG_SHARE = 0.8
SOC_TARGET = 60.0
SLOW_MS = 100.0
ETA = 0.95

MODES = ("frequency_regulation", "peak_shaving", "arbitrage", "standby")
FR = "frequency_regulation"
LOCATIONS = ["Київ", "Львів", "Одеса", "Харків", "Дніпро", "Запоріжжя", "Вінниця", "Полтава", "Черкаси",
             "Житомир", "Рівне", "Луцьк", "Тернопіль", "Хмельницький", "Чернівці", "Ужгород",
             "Івано-Франківськ", "Суми", "Чернігів", "Кропивницький"]
FR_INITIAL_SOC = [62, 55, 48, 70, 58, 66, 52, 75, 60, 35, 88, 45]
CHRONIC_SLOW = {9: 78.0}

SCENARIOS = {
    "freq_dip": "падіння частоти мережі (offset, Гц; за замовчуванням -0.15) на seconds с",
    "freq_rise": "зростання частоти мережі (offset, Гц; за замовчуванням +0.15) на seconds с",
    "slow_response": "повільний відгук станції (factor, за замовчуванням x4) на seconds с",
    "soc_low": "SOC станції утримується на рівні soc (за замовчуванням 30 %) на seconds с",
    "soc_high": "SOC станції утримується на рівні soc (за замовчуванням 90 %) на seconds с",
    "regulation_fail": "збій контуру керування: станція не відпрацьовує уставку на seconds с",
}

L = ["station"]
M_POWER = Gauge("bess_power_mw", "Активна потужність BESS, МВт (+ заряд / − розряд)", L)
M_SETPOINT = Gauge("bess_power_setpoint_mw", "Уставка потужності (запит регулятора/графіка), МВт (+ заряд / − розряд)", L)
M_SOC = Gauge("bess_soc_percent", "Рівень заряду (State of Charge), %", L)
M_SOH = Gauge("bess_soh_percent", "Стан здоров'я батареї (State of Health), %", L)
M_TEMP = Gauge("bess_temperature_celsius", "Температура батарейних модулів, °C", L)
M_FREQ = Gauge("bess_grid_frequency_hz", "Частота мережі в точці підключення станції, Гц", L)
M_MODE = Gauge("bess_mode", "Режим роботи станції (1 — активний режим)", ["station", "mode"])
M_RATED = Gauge("bess_rated_power_mw", "Номінальна потужність станції, МВт", L)
M_CAPACITY = Gauge("bess_capacity_mwh", "Номінальна ємність станції, МВт·год", L)
M_REG_CAP = Gauge("bess_regulation_capacity_mw", "Регулювальна потужність, заявлена на ринок FCR, МВт", L)
M_INFO = Gauge("bess_station_info", "Довідкова інформація про станцію (значення завжди 1)", ["station", "location"])
M_CYCLES = Counter("bess_cycles", "Кількість еквівалентних повних циклів (накопичувально)", L)
M_ENERGY = Counter("bess_energy_mwh", "Енергія заряду/розряду, МВт·год", ["station", "direction"])
M_RT = Histogram("bess_response_time_ms", "Час відгуку BESS на нову уставку регулювання частоти, мс", L,
                 buckets=(10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 120, 150, 200, 300, 500, 1000))
M_RT_LAST = Gauge("bess_response_time_last_ms", "Останній виміряний час відгуку, мс", L)
M_ACC = Gauge("bess_regulation_accuracy_ratio", "Точність регулювання на останньому такті (0..1)", L)
M_SCORE = Gauge("bess_performance_score", "Performance score регулювання, ковзне середнє за 60 с (0..1)", L)
M_REVENUE = Counter("bess_regulation_revenue_eur", "Дохід від регулювання частоти, EUR", L)
M_EXCURSIONS = Counter("bess_frequency_excursions", "Кількість виходів частоти за межі ±0.1 Гц", ["direction"])
for _direction in ("under", "over"):
    M_EXCURSIONS.labels(_direction)
M_SCEN = Gauge("bess_scenario_active", "Примусовий сценарій активний (1) / завершений (0)", ["scenario", "station"])
M_TICKS = Counter("bess_exporter_ticks", "Кількість тактів симуляції")
M_FCR_PRICE = Gauge("bess_fcr_price_eur_per_mw_h", "Припущена ціна регулювальної потужності, EUR/МВт/год")
M_SENT = Counter("bess_messages_sent", "Кількість повідомлень телеметрії, відправлених у Kafka", ["station", "status"])
M_WEBHOOK = Counter("bess_grafana_notifications", "Отримано сповіщень від Grafana (webhook)", ["status"])

def clamp(x, lo, hi):
    return lo if x < lo else hi if x > hi else x

class Grid:

    def __init__(self, rng):
        self.rng = rng
        self.ou = 0.0
        self.events = []
        self.forced = 0.0
        self.forced_target = 0.0
        self.f = F_NOM
        self.outside = False

    def step(self, t, auto_events):
        theta, sigma = 1 / 30.0, 0.0052
        self.ou += -theta * self.ou * TICK + sigma * math.sqrt(TICK) * self.rng.gauss(0, 1)
        if auto_events and self.rng.random() < TICK / 900.0:
            amp = self.rng.uniform(0.08, 0.22) * (-1 if self.rng.random() < 0.7 else 1)
            self.events.append([t, amp, self.rng.uniform(20, 60)])
        ev = 0.0
        for e in self.events:
            age = t - e[0]
            ev += e[1] * min(1.0, age / 4.0) * math.exp(-max(0.0, age - 4.0) / e[2])
        self.events = [e for e in self.events if t - e[0] < 8 * e[2]]
        self.forced += clamp(self.forced_target - self.forced, -0.08, 0.08)
        self.f = F_NOM + self.ou + ev + self.forced + self.rng.gauss(0, 0.002)
        outside = abs(self.f - F_NOM) > 0.1
        if outside and not self.outside:
            M_EXCURSIONS.labels("under" if self.f < F_NOM else "over").inc()
        self.outside = outside
        return self.f

class Station:
    def __init__(self, idx, rng):
        self.idx = idx
        self.name = f"BESS_{idx:03d}"
        self.location = LOCATIONS[(idx - 1) % len(LOCATIONS)]
        self.rng = random.Random(rng.random())
        r = self.rng
        self.rated = float(round(r.uniform(10, 50)))
        self.capacity = float(min(100.0, max(20.0, round(self.rated * r.choice([1.0, 1.5, 2.0])))))
        self.reg_mw = round(self.rated * REG_SHARE, 1)
        if idx <= 12:
            self.mode = FR
            self.soc = float(FR_INITIAL_SOC[idx - 1])
        else:
            self.mode = "peak_shaving" if idx <= 15 else "arbitrage" if idx <= 18 else "standby"
            self.soc = r.uniform(30, 80)
        self.soh = r.uniform(90, 99.5)
        self.base_rt = CHRONIC_SLOW.get(idx, r.uniform(22, 55))
        self.temp = 20.0 + r.uniform(0, 3)
        self.power = 0.0
        self.setpoint = 0.0
        self.rt_last = None
        self.delay_score = 1.0
        self.scores = deque(maxlen=60)
        self.episode_until = 0.0
        self.episode_factor = 1.0
        if KAFKA_BOOTSTRAP:
            for status in ("success", "error"):
                M_SENT.labels(self.name, status)
        M_CYCLES.labels(self.name).inc(r.randint(150, 2200))
        M_RATED.labels(self.name).set(self.rated)
        M_CAPACITY.labels(self.name).set(self.capacity)
        M_REG_CAP.labels(self.name).set(self.reg_mw if self.mode == FR else 0)
        M_INFO.labels(self.name, self.location).set(1)
        self.publish_mode()

    def publish_mode(self):
        for m in MODES:
            M_MODE.labels(self.name, m).set(1 if m == self.mode else 0)
        M_REG_CAP.labels(self.name).set(self.reg_mw if self.mode == FR else 0)
        if self.mode != FR:
            for g in (M_ACC, M_SCORE):
                try:
                    g.remove(self.name)
                except KeyError:
                    pass
            self.scores.clear()

    def schedule(self, hour):
        r = self.rated
        wobble = 1.0 + 0.05 * math.sin(hour * 7.3 + self.idx)
        if self.mode == "peak_shaving":
            if 8 <= hour < 11 or 18 <= hour < 22:
                return -0.7 * r * wobble
            if 1 <= hour < 5:
                return 0.35 * r
            return 0.0
        if self.mode == "arbitrage":
            if 2 <= hour < 6:
                return 0.5 * r
            if 11 <= hour < 14:
                return 0.4 * r
            if 18 <= hour < 21:
                return -0.8 * r * wobble
            return 0.0
        return 0.0

    def step(self, t, f, hour, scen, auto_events):
        r = self.rng
        df = f - F_NOM
        f_meas = f + r.gauss(0, 0.0015)
        prev_set = self.setpoint
        if self.mode == FR:
            req = 0.0 if abs(df) <= DEADBAND_HZ else self.reg_mw * clamp(df / FULL_ACTIVATION_HZ, -1, 1)
            restore = 0.0
            if abs(df) < 0.05:
                restore = 0.1 * self.rated * clamp((SOC_TARGET - self.soc) / 20.0, -1, 1)
            setpoint = req + restore
        else:
            setpoint = self.schedule(hour)
        self.setpoint = setpoint

        charge_cap = self.rated * clamp((95.0 - self.soc) / 10.0, 0, 1)
        discharge_cap = self.rated * clamp((self.soc - 10.0) / 30.0, 0, 1)
        target = clamp(setpoint, -discharge_cap, charge_cap)

        failing = ("regulation_fail", self.name) in scen
        rt = None
        if self.mode == FR and (abs(df) > DEADBAND_HZ or abs(setpoint - prev_set) > 0.002 * self.rated):
            if auto_events and t >= self.episode_until and r.random() < TICK / (4 * 3600.0):
                self.episode_until = t + r.uniform(60, 180)
                self.episode_factor = r.uniform(2.2, 3.0)
            factor = self.episode_factor if t < self.episode_until else 1.0
            sc = scen.get(("slow_response", self.name))
            if sc:
                factor *= sc["factor"]
            rt = self.base_rt * factor * r.lognormvariate(0, 0.25) + r.expovariate(1 / 4.0)
            if failing:
                rt = r.uniform(400, 900)
            rt = clamp(rt, 8.0, 2000.0)
            self.rt_last = rt
            M_RT.labels(self.name).observe(rt)
            M_RT_LAST.labels(self.name).set(round(rt, 1))
            self.delay_score = 1.0 if rt <= SLOW_MS else max(0.0, 1.0 - (rt - SLOW_MS) / 400.0)

        lag = rt if rt is not None else (self.base_rt if self.mode == FR else 200.0)
        achieved = 1.0 - math.exp(-max(0.0, 1000.0 - lag) / 150.0)
        if failing:
            power = self.power * 0.97 + r.gauss(0, 0.01 * self.rated)
        else:
            power = self.power + (target - self.power) * achieved + r.gauss(0, 0.012 * self.rated)
        power = clamp(power, -discharge_cap, charge_cap)
        self.power = power

        e = power * TICK / 3600.0
        if e >= 0:
            self.soc += e * ETA / self.capacity * 100
            M_ENERGY.labels(self.name, "charge").inc(e)
        else:
            self.soc += e / ETA / self.capacity * 100
            M_ENERGY.labels(self.name, "discharge").inc(-e)
            d_cycles = -e / self.capacity
            M_CYCLES.labels(self.name).inc(d_cycles)
            self.soh -= d_cycles * 0.004 * (2.0 if self.temp > 35 else 1.0)
        self.soc = clamp(self.soc, 0.0, 100.0)
        for name in ("soc_low", "soc_high"):
            sc = scen.get((name, self.name))
            if sc:
                self.soc = sc["soc"] + r.gauss(0, 0.05)

        ambient = 18.0 + 6.0 * math.sin(2 * math.pi * (hour - 9) / 24)
        t_target = ambient + 14.0 * abs(power) / self.rated
        self.temp += (t_target - self.temp) * TICK / 300.0 + r.gauss(0, 0.03)

        M_POWER.labels(self.name).set(round(power, 3))
        M_SETPOINT.labels(self.name).set(round(setpoint, 3))
        M_SOC.labels(self.name).set(round(self.soc, 2))
        M_SOH.labels(self.name).set(round(self.soh, 3))
        M_TEMP.labels(self.name).set(round(self.temp, 2))
        M_FREQ.labels(self.name).set(round(f_meas, 4))

        self.telemetry = {"station": self.name, "timestamp": round(t, 3), "mode": self.mode,
                          "power_mw": round(power, 3), "setpoint_mw": round(setpoint, 3), "soc_percent": round(self.soc, 2),
                          "soh_percent": round(self.soh, 3), "frequency_hz": round(f_meas, 4),
                          "temperature_c": round(self.temp, 2), "response_time_ms": None if rt is None else round(rt, 1)}

        if self.mode == FR:
            err = abs(power - setpoint)
            accuracy = 1.0 - min(1.0, err / max(abs(setpoint), 0.2 * self.reg_mw))
            if self.soc < 40:
                readiness = max(0.0, (self.soc - 10.0) / 30.0)
            elif self.soc > 85:
                readiness = max(0.0, (95.0 - self.soc) / 10.0)
            else:
                readiness = 1.0
            self.scores.append(0.5 * accuracy + 0.3 * self.delay_score + 0.2 * readiness)
            score = sum(self.scores) / len(self.scores)
            M_ACC.labels(self.name).set(round(accuracy, 4))
            M_SCORE.labels(self.name).set(round(score, 4))
            pay = score if score >= 0.4 else 0.0
            M_REVENUE.labels(self.name).inc(self.reg_mw * FCR_PRICE * TICK / 3600.0 * pay)

class Publisher(threading.Thread):

    def __init__(self):
        super().__init__(daemon=True)
        self.q = queue.Queue(maxsize=50)
        self.producer = None
        self.retry_at = 0.0

    def submit(self, batch):
        try:
            self.q.put_nowait(batch)
        except queue.Full:
            self.count(batch, "error")

    @staticmethod
    def count(batch, status):
        for m in batch:
            M_SENT.labels(m["station"], status).inc()

    def connect(self):
        from kafka import KafkaProducer
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError
        admin = KafkaAdminClient(bootstrap_servers=[KAFKA_BOOTSTRAP])
        try:
            admin.create_topics([NewTopic(KAFKA_TOPIC, num_partitions=3, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
        finally:
            admin.close()
        self.producer = KafkaProducer(bootstrap_servers=[KAFKA_BOOTSTRAP], acks="all", linger_ms=20, max_block_ms=2000,
                                      key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode("utf-8"))
        print(json.dumps({"event": "kafka_connected", "bootstrap": KAFKA_BOOTSTRAP, "topic": KAFKA_TOPIC}), flush=True)

    def send(self, m):
        ok, err = M_SENT.labels(m["station"], "success"), M_SENT.labels(m["station"], "error")
        try:
            fut = self.producer.send(KAFKA_TOPIC, key=m["station"], value=m)
            fut.add_callback(lambda _md: ok.inc())
            fut.add_errback(lambda _e: err.inc())
        except Exception:
            err.inc()

    def run(self):
        while True:
            batch = self.q.get()
            if self.producer is None and time.monotonic() >= self.retry_at:
                try:
                    self.connect()
                except Exception as e:
                    self.retry_at = time.monotonic() + 5
                    print(json.dumps({"event": "kafka_unavailable", "error": repr(e)}), flush=True)
            if self.producer is None:
                self.count(batch, "error")
                continue
            for m in batch:
                self.send(m)

class Fleet:
    def __init__(self):
        self.publisher = None
        if KAFKA_BOOTSTRAP:
            self.publisher = Publisher()
            self.publisher.start()
        self.lock = threading.Lock()
        self.rng = random.Random(SEED)
        self.grid = Grid(random.Random(SEED + 1))
        self.stations = [Station(i, self.rng) for i in range(1, N_STATIONS + 1)]
        self.by_name = {s.name: s for s in self.stations}
        self.scen = {}
        self.auto_events = AUTO_EVENTS
        self.ticks = 0
        self.t0 = time.time()
        self.notifications = deque(maxlen=200)
        M_FCR_PRICE.set(FCR_PRICE)

    def tick(self):
        now = time.time()
        with self.lock:
            self.expire(now)
            lt = time.gmtime(now + UTC_OFFSET * 3600)
            hour = lt.tm_hour + lt.tm_min / 60.0
            f = self.grid.step(now, self.auto_events)
            for s in self.stations:
                s.step(now, f, hour, self.scen, self.auto_events)
            self.ticks += 1
            batch = [s.telemetry for s in self.stations]
        M_TICKS.inc()
        if self.publisher:
            self.publisher.submit(batch)

    def start(self, name, q):
        if name not in SCENARIOS:
            raise ValueError(f"unknown scenario {name!r}; available: {', '.join(SCENARIOS)}")
        seconds = float(q.get("seconds", 60))
        now = time.time()
        with self.lock:
            if name in ("freq_dip", "freq_rise"):
                offset = float(q.get("offset", -0.15 if name == "freq_dip" else 0.15))
                self.scen = {k: v for k, v in self.scen.items() if k[0] not in ("freq_dip", "freq_rise")}
                key, params = (name, "grid"), {"offset": offset}
                self.grid.forced_target = offset
            else:
                st = q.get("station", "BESS_003")
                if st not in self.by_name:
                    raise ValueError(f"unknown station {st!r}")
                key, params = (name, st), {}
                if name == "slow_response":
                    params["factor"] = float(q.get("factor", 4.0))
                elif name in ("soc_low", "soc_high"):
                    params["soc"] = float(q.get("soc", 30.0 if name == "soc_low" else 90.0))
                    prev = self.scen.get(key)
                    params["saved_soc"] = prev["saved_soc"] if prev else self.by_name[st].soc
            params.update(until=now + seconds, started=now, seconds=seconds)
            self.scen[key] = params
            M_SCEN.labels(key[0], key[1]).set(1)
            return {"scenario": key[0], "target": key[1], **params}

    def end(self, key):
        params = self.scen.pop(key, None)
        if params is None:
            return
        M_SCEN.labels(key[0], key[1]).set(0)
        if key[0] in ("freq_dip", "freq_rise"):
            self.grid.forced_target = 0.0
        if "saved_soc" in params:
            self.by_name[key[1]].soc = params["saved_soc"]

    def expire(self, now):
        for key in [k for k, v in self.scen.items() if v["until"] <= now]:
            self.end(key)

    def clear(self, name=None, station=None):
        with self.lock:
            keys = [k for k in self.scen if (name is None or k[0] == name) and (station is None or k[1] == station)]
            for k in keys:
                self.end(k)
            return [list(k) for k in keys]

    def set_mode(self, station, mode):
        if mode not in MODES:
            raise ValueError(f"unknown mode {mode!r}; available: {', '.join(MODES)}")
        with self.lock:
            s = self.by_name.get(station)
            if s is None:
                raise ValueError(f"unknown station {station!r}")
            s.mode = mode
            s.publish_mode()
            return {"station": station, "mode": mode}

    def status(self):
        with self.lock:
            now = time.time()
            return {
                "auto_events": self.auto_events,
                "grid_frequency_hz": round(self.grid.f, 4),
                "active": [{"scenario": k[0], "target": k[1], "remaining_s": round(v["until"] - now, 1),
                            **{p: v[p] for p in v if p not in ("until", "started")}} for k, v in self.scen.items()],
                "available": SCENARIOS,
                "stations": {s.name: {"mode": s.mode, "rated_mw": s.rated, "capacity_mwh": s.capacity,
                                      "soc": round(s.soc, 1), "base_response_ms": round(s.base_rt, 1),
                                      "location": s.location} for s in self.stations},
            }

FLEET = None

class Handler(BaseHTTPRequestHandler):
    server_version = "bess-exporter/1.0"

    def log_message(self, fmt, *args):
        pass

    def send(self, code, body, ctype="application/json; charset=utf-8"):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False, indent=1).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urlparse(self.path)
        q = {k: v[-1] for k, v in parse_qs(u.query).items()}
        parts = [p for p in u.path.split("/") if p]
        try:
            if u.path == "/metrics":
                self.send(200, generate_latest(), CONTENT_TYPE_LATEST)
            elif u.path in ("/", "/health"):
                self.send(200, {"status": "ok", "ticks": FLEET.ticks, "uptime_s": round(time.time() - FLEET.t0)})
            elif u.path == "/scenarios":
                self.send(200, FLEET.status())
            elif parts[:2] == ["scenario", "clear"]:
                cleared = FLEET.clear(q.get("name"), q.get("station"))
                print(json.dumps({"event": "scenario_clear", "cleared": cleared}), flush=True)
                self.send(200, {"cleared": cleared})
            elif len(parts) == 2 and parts[0] == "scenario":
                res = FLEET.start(parts[1], q)
                print(json.dumps({"event": "scenario_start", **res}, ensure_ascii=False), flush=True)
                self.send(200, res)
            elif u.path == "/control":
                if "auto_events" in q:
                    FLEET.auto_events = q["auto_events"] not in ("0", "false", "no")
                self.send(200, {"auto_events": FLEET.auto_events})
            elif u.path == "/mode":
                self.send(200, FLEET.set_mode(q.get("station", ""), q.get("mode", "")))
            elif u.path == "/grafana-webhook":
                self.send(200, list(FLEET.notifications))
            else:
                self.send(404, {"error": "not found", "path": u.path})
        except ValueError as e:
            self.send(400, {"error": str(e)})

    def do_POST(self):
        if urlparse(self.path).path != "/grafana-webhook":
            self.send(404, {"error": "not found"})
            return
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b"{}"
        try:
            body = json.loads(raw or b"{}")
        except ValueError:
            body = {"raw": raw.decode(errors="replace")}
        received = time.time()
        for a in body.get("alerts", []) or []:
            status = a.get("status", "unknown")
            M_WEBHOOK.labels(status).inc()
            item = {"received": received, "status": status, "labels": a.get("labels", {}),
                    "startsAt": a.get("startsAt"), "endsAt": a.get("endsAt")}
            FLEET.notifications.append(item)
            print(json.dumps({"event": "grafana_notification", **item}, ensure_ascii=False), flush=True)
        self.send(200, {"ok": True})

def main():
    global FLEET
    FLEET = Fleet()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print(json.dumps({"event": "started", "port": PORT, "stations": N_STATIONS, "seed": SEED,
                      "fcr_price_eur_per_mw_h": FCR_PRICE, "auto_events": AUTO_EVENTS}), flush=True)
    nxt = time.monotonic()
    while True:
        FLEET.tick()
        nxt += TICK
        delay = nxt - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        else:
            nxt = time.monotonic()

if __name__ == "__main__":
    main()
