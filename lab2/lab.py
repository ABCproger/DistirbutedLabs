"""Lab 2, variant 10 (BESS), sub-variant A: Cassandra basics.

8 battery energy storage systems (BESS_001..008), one day of telemetry.
Modes: charge / discharge / standby.

Stages (all run by default):
  1. connect, create keyspace + 4 tables (+ 1 experimental table)
  2. generate one day of readings (1-minute interval by default)
  3. insert readings, measuring three insert methods
  4. build daily balance and mode analytics from data read back from Cassandra
  5. basic analysis: counts, averages, latest readings
  6. variant research: how the mode in the partition key changes partition sizes and query speed
  7. sub-variant A: average and maximum discharge power per BESS

Usage:
  .venv/bin/python lab.py                       # date = 2026-10-29, interval 1 min
  .venv/bin/python lab.py --date 2026-10-30 --interval 5
"""
import argparse
import datetime
import math
import random
import statistics
import subprocess
import time
from collections import defaultdict

from cassandra import InvalidRequest
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import BatchStatement, BatchType

KEYSPACE = "bess_monitoring"
MODES = ["charge", "discharge", "standby"]

DEVICES = {
    "BESS_001": ("Kyiv", 4000, 2000),
    "BESS_002": ("Lviv", 2000, 1000),
    "BESS_003": ("Odesa", 3000, 1500),
    "BESS_004": ("Dnipro", 6000, 3000),
    "BESS_005": ("Kharkiv", 2000, 1000),
    "BESS_006": ("Zaporizhzhia", 8000, 4000),
    "BESS_007": ("Vinnytsia", 1000, 500),
    "BESS_008": ("Rivne", 2000, 1000),
}
SOLAR_COUPLED = {"BESS_001", "BESS_003", "BESS_006", "BESS_008"}

SCHEMA = [
    f"""CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
        WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}""",
    f"""CREATE TABLE IF NOT EXISTS {KEYSPACE}.bess_state_by_device (
        device_id text, date date, ts timestamp,
        mode text, soc double, power_kw double, voltage_v double, current_a double,
        temperature_c double, grid_frequency double,
        PRIMARY KEY ((device_id, date), ts)
    ) WITH CLUSTERING ORDER BY (ts DESC)""",
    f"""CREATE TABLE IF NOT EXISTS {KEYSPACE}.bess_readings_by_mode (
        mode text, date date, ts timestamp, device_id text,
        soc double, power_kw double, temperature_c double,
        PRIMARY KEY ((mode, date), ts, device_id)
    ) WITH CLUSTERING ORDER BY (ts DESC, device_id ASC)""",
    f"""CREATE TABLE IF NOT EXISTS {KEYSPACE}.bess_daily_balance (
        date date, device_id text,
        readings int, energy_charged_kwh double, energy_discharged_kwh double, net_energy_kwh double,
        soc_min double, soc_max double, soc_avg double, temp_max_c double, equivalent_cycles double,
        PRIMARY KEY ((date), device_id)
    )""",
    f"""CREATE TABLE IF NOT EXISTS {KEYSPACE}.bess_mode_analytics (
        mode text, date date, device_id text,
        readings int, minutes_in_mode double, energy_kwh double,
        avg_power_kw double, max_power_kw double, avg_temperature_c double,
        PRIMARY KEY ((mode), date, device_id)
    ) WITH CLUSTERING ORDER BY (date DESC, device_id ASC)""",
    f"""CREATE TABLE IF NOT EXISTS {KEYSPACE}.bess_readings_by_mode_hour (
        mode text, date date, hour int, ts timestamp, device_id text,
        soc double, power_kw double, temperature_c double,
        PRIMARY KEY ((mode, date, hour), ts, device_id)
    ) WITH CLUSTERING ORDER BY (ts DESC, device_id ASC)""",
]

ALL_TABLES = ["bess_state_by_device", "bess_readings_by_mode", "bess_daily_balance",
              "bess_mode_analytics", "bess_readings_by_mode_hour"]

def header(title):
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")

def planned_mode(device_id, minute, offset):
    m = (minute - offset) % 1440
    if m < 360:
        return "charge"
    if 480 <= m < 660:
        return "discharge"
    if 690 <= m < 960 and device_id in SOLAR_COUPLED:
        return "charge"
    if 1020 <= m < 1320:
        return "discharge"
    return "standby"

def generate_day(day, interval_min, rnd):
    readings = []
    dt_h = interval_min / 60
    for device_id, (_, capacity, rated) in DEVICES.items():
        offset = rnd.randint(-40, 40)
        soc = rnd.uniform(25, 45)
        temp = rnd.uniform(16, 20)
        load = rnd.uniform(0.75, 0.95)
        blip_left = 0
        for minute in range(0, 1440, interval_min):
            mode = planned_mode(device_id, minute, offset)
            if mode == "standby":
                if blip_left <= 0 and rnd.random() < 0.015 * interval_min:
                    blip_left = rnd.randint(5, 20)
                if blip_left > 0:
                    mode = "discharge"
                    blip_left -= interval_min
            if mode == "charge" and soc >= 95 or mode == "discharge" and soc <= 8:
                mode = "standby"

            if mode == "charge":
                power = -rated * load * rnd.uniform(0.85, 1.05)
            elif mode == "discharge":
                power = rated * load * rnd.uniform(0.8, 1.1)
            else:
                power = rnd.uniform(-0.01, 0.01) * rated
            power = max(-rated, min(rated, power))

            soc = max(5.0, min(97.0, soc - power * dt_h / capacity * 100))
            ambient = 12 + 6 * math.sin((minute / 60 - 9) / 24 * 2 * math.pi)
            target = ambient + 18 * abs(power) / rated
            temp += (target - temp) * min(1.0, 0.04 * interval_min)
            voltage = 720 + 1.6 * soc - 0.02 * power / rated * 100 + rnd.gauss(0, 1.5)

            readings.append({
                "device_id": device_id,
                "date": day,
                "ts": datetime.datetime.combine(day, datetime.time()) + datetime.timedelta(minutes=minute),
                "mode": mode,
                "soc": round(soc, 2),
                "power_kw": round(power, 1),
                "voltage_v": round(voltage, 1),
                "current_a": round(power * 1000 / voltage, 1),
                "temperature_c": round(temp + rnd.gauss(0, 0.2), 2),
                "grid_frequency": round(rnd.gauss(50.0, 0.03), 3),
            })
    return readings

STATE_COLS = ["device_id", "date", "ts", "mode", "soc", "power_kw", "voltage_v", "current_a",
              "temperature_c", "grid_frequency"]
MODE_COLS = ["mode", "date", "ts", "device_id", "soc", "power_kw", "temperature_c"]
MODE_HOUR_COLS = ["mode", "date", "hour", "ts", "device_id", "soc", "power_kw", "temperature_c"]

def insert_sql(table, cols):
    return f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"

def insert_sync(session, stmt, rows):
    for row in rows:
        session.execute(stmt, row)

def insert_batches(session, stmt, rows, partition_of, batch_size=20):
    by_partition = defaultdict(list)
    for row in rows:
        by_partition[partition_of(row)].append(row)
    for part_rows in by_partition.values():
        for i in range(0, len(part_rows), batch_size):
            batch = BatchStatement(batch_type=BatchType.UNLOGGED)
            for row in part_rows[i:i + batch_size]:
                batch.add(stmt, row)
            session.execute(batch)

def insert_concurrent(session, stmt, rows):
    for ok, result in execute_concurrent_with_args(session, stmt, rows, concurrency=64):
        if not ok:
            raise result

def timed(fn, *args):
    start = time.perf_counter()
    fn(*args)
    return time.perf_counter() - start

def stage_insert(session, readings):
    header("3. Вставка даних")
    state_stmt = session.prepare(insert_sql("bess_state_by_device", STATE_COLS))
    mode_stmt = session.prepare(insert_sql("bess_readings_by_mode", MODE_COLS))
    mode_hour_stmt = session.prepare(insert_sql("bess_readings_by_mode_hour", MODE_HOUR_COLS))

    state_rows = [tuple(r[c] for c in STATE_COLS) for r in readings]
    mode_rows = [tuple(r[c] for c in MODE_COLS) for r in readings]
    mode_hour_rows = [(r["mode"], r["date"], r["ts"].hour, r["ts"], r["device_id"], r["soc"],
                       r["power_kw"], r["temperature_c"]) for r in readings]

    n = len(state_rows)
    print(f"Записів на таблицю: {n}. Порівняння способів вставки у bess_state_by_device "
          f"(prepared statements; однакові ключі просто перезаписуються):")
    results = [
        ("синхронно, по одному", timed(insert_sync, session, state_stmt, state_rows)),
        ("UNLOGGED BATCH по партиціях (20)", timed(insert_batches, session, state_stmt, state_rows,
                                                   lambda r: (r[0], r[1]))),
        ("асинхронно, concurrency=64", timed(insert_concurrent, session, state_stmt, state_rows)),
    ]
    print(f"  {'Спосіб':<36}{'час, с':>10}{'записів/с':>12}{'мс/запис':>10}")
    for name, sec in results:
        print(f"  {name:<36}{sec:>10.2f}{n / sec:>12.0f}{sec / n * 1000:>10.3f}")

    sec_mode = timed(insert_concurrent, session, mode_stmt, mode_rows)
    sec_hour = timed(insert_concurrent, session, mode_hour_stmt, mode_hour_rows)
    print(f"  bess_readings_by_mode:      {n} записів за {sec_mode:.2f} с (async)")
    print(f"  bess_readings_by_mode_hour: {n} записів за {sec_hour:.2f} с (async)")

def stage_aggregates(session, day, interval_min):
    header("4. Добові баланси та аналітика за режимами (з даних, прочитаних із Cassandra)")
    dt_h = interval_min / 60

    read_device = session.prepare(
        "SELECT soc, power_kw, temperature_c FROM bess_state_by_device WHERE device_id = ? AND date = ?")
    insert_balance = session.prepare(insert_sql("bess_daily_balance", [
        "date", "device_id", "readings", "energy_charged_kwh", "energy_discharged_kwh", "net_energy_kwh",
        "soc_min", "soc_max", "soc_avg", "temp_max_c", "equivalent_cycles"]))
    for device_id, (_, capacity, _) in DEVICES.items():
        rows = list(session.execute(read_device, (device_id, day)))
        charged = sum(-r.power_kw for r in rows if r.power_kw < 0) * dt_h
        discharged = sum(r.power_kw for r in rows if r.power_kw > 0) * dt_h
        socs = [r.soc for r in rows]
        session.execute(insert_balance, (
            day, device_id, len(rows), round(charged, 1), round(discharged, 1), round(discharged - charged, 1),
            min(socs), max(socs), round(statistics.mean(socs), 2), max(r.temperature_c for r in rows),
            round(discharged / capacity, 2)))

    read_mode = session.prepare(
        "SELECT device_id, power_kw, temperature_c FROM bess_readings_by_mode WHERE mode = ? AND date = ?")
    insert_mode = session.prepare(insert_sql("bess_mode_analytics", [
        "mode", "date", "device_id", "readings", "minutes_in_mode", "energy_kwh",
        "avg_power_kw", "max_power_kw", "avg_temperature_c"]))
    for mode in MODES:
        by_device = defaultdict(list)
        for r in session.execute(read_mode, (mode, day)):
            by_device[r.device_id].append(r)
        for device_id, rows in sorted(by_device.items()):
            powers = [abs(r.power_kw) for r in rows]
            session.execute(insert_mode, (
                mode, day, device_id, len(rows), float(len(rows) * interval_min),
                round(sum(powers) * dt_h, 1), round(statistics.mean(powers), 1), max(powers),
                round(statistics.mean(r.temperature_c for r in rows), 2)))

    print(f"Добовий баланс ({day}):")
    print(f"  {'device':<10}{'записів':>8}{'заряд, кВт·год':>16}{'розряд, кВт·год':>17}"
          f"{'net':>9}{'SOC min-max, %':>17}{'T max':>8}{'цикли':>7}")
    for r in session.execute("SELECT * FROM bess_daily_balance WHERE date = %s", (day,)):
        print(f"  {r.device_id:<10}{r.readings:>8}{r.energy_charged_kwh:>16.0f}{r.energy_discharged_kwh:>17.0f}"
              f"{r.net_energy_kwh:>9.0f}{f'{r.soc_min:.0f}-{r.soc_max:.0f}':>17}{r.temp_max_c:>8.1f}"
              f"{r.equivalent_cycles:>7.2f}")

    print("\nАналітика за режимами (сума по всіх BESS):")
    print(f"  {'mode':<11}{'записів':>8}{'год у режимі':>14}{'енергія, кВт·год':>18}{'сер. |P|, кВт':>15}"
          f"{'сер. T, °C':>12}")
    for mode in MODES:
        rows = list(session.execute("SELECT * FROM bess_mode_analytics WHERE mode = %s AND date = %s",
                                    (mode, day)))
        readings = sum(r.readings for r in rows)
        avg_power = sum(r.avg_power_kw * r.readings for r in rows) / readings
        avg_temp = sum(r.avg_temperature_c * r.readings for r in rows) / readings
        print(f"  {mode:<11}{readings:>8}{sum(r.minutes_in_mode for r in rows) / 60:>14.1f}"
              f"{sum(r.energy_kwh for r in rows):>18.0f}{avg_power:>15.1f}{avg_temp:>12.1f}")

def stage_analysis(session, day):
    header("5. Базовий аналіз")
    print("Кількість записів у таблицях:")
    for table in ALL_TABLES:
        count = session.execute(f"SELECT COUNT(*) FROM {table}").one()[0]
        print(f"  {table:<30}{count:>8}")

    print("\nСередні значення за добу (CQL-агрегати avg/max в межах партиції device_id+date):")
    agg = session.prepare(
        "SELECT COUNT(*) AS n, avg(soc) AS soc, avg(power_kw) AS p, avg(temperature_c) AS t, "
        "max(temperature_c) AS tmax, avg(voltage_v) AS v FROM bess_state_by_device WHERE device_id = ? AND date = ?")
    print(f"  {'device':<10}{'місто':<14}{'n':>6}{'сер. SOC, %':>13}{'сер. P, кВт':>13}{'сер. U, В':>11}"
          f"{'сер. T, °C':>12}{'max T, °C':>11}")
    totals = defaultdict(list)
    for device_id, (city, _, _) in DEVICES.items():
        r = session.execute(agg, (device_id, day)).one()
        print(f"  {device_id:<10}{city:<14}{r.n:>6}{r.soc:>13.1f}{r.p:>13.1f}{r.v:>11.1f}{r.t:>12.1f}{r.tmax:>11.1f}")
        for key in ("soc", "v", "t"):
            totals[key].append(getattr(r, key))
    print(f"  Загалом: SOC = {statistics.mean(totals['soc']):.1f} %, напруга = {statistics.mean(totals['v']):.1f} В, "
          f"температура = {statistics.mean(totals['t']):.1f} °C")

    print("\nОстанні 5 показань BESS_003 (clustering ts DESC -> перші рядки партиції):")
    rows = session.execute("SELECT ts, mode, soc, power_kw, voltage_v, temperature_c FROM bess_state_by_device "
                           "WHERE device_id = 'BESS_003' AND date = %s LIMIT 5", (day,))
    for r in rows:
        print(f"  {r.ts:%Y-%m-%d %H:%M}  {r.mode:<10} SOC={r.soc:6.2f}%  P={r.power_kw:8.1f} кВт  "
              f"U={r.voltage_v:6.1f} В  T={r.temperature_c:5.2f} °C")

def partition_stats(session, sql, keys):
    stmt = session.prepare(sql)
    counts = {key: session.execute(stmt, key).one()[0] for key in keys}
    nonempty = [c for c in counts.values() if c]
    return counts, nonempty

def bench(session, stmt, params, repeats):
    times, rows = [], 0
    for _ in range(repeats):
        start = time.perf_counter()
        rows = len(list(session.execute(stmt, params)))
        times.append((time.perf_counter() - start) * 1000)
    times.sort()
    return statistics.mean(times), times[int(len(times) * 0.95) - 1], rows

def nodetool_partition_bytes():
    try:
        subprocess.run(["docker", "exec", "cassandra", "nodetool", "flush", KEYSPACE],
                       check=True, capture_output=True, timeout=120)
        out = subprocess.run(["docker", "exec", "cassandra", "nodetool", "tablestats", KEYSPACE],
                             check=True, capture_output=True, text=True, timeout=120).stdout
    except (OSError, subprocess.SubprocessError):
        return {}
    stats, table = {}, None
    for line in out.splitlines():
        line = line.strip()
        if line.startswith("Table:"):
            table = line.split(":", 1)[1].strip()
            stats[table] = {}
        elif table and line.startswith(("Compacted partition maximum bytes", "Compacted partition mean bytes")):
            name, value = line.split(":", 1)
            stats[table]["max" if "maximum" in name else "mean"] = int(value)
    return stats

def stage_variant_research(session, day, repeats):
    header("6. Дослідження варіанту: як режим роботи впливає на структуру ключів і швидкість запитів")

    print("6.1 Розмір партицій (рядків у партиції) за добу:")
    by_device, dev_sizes = partition_stats(
        session, "SELECT COUNT(*) FROM bess_state_by_device WHERE device_id = ? AND date = ?",
        [(d, day) for d in DEVICES])
    by_mode, mode_sizes = partition_stats(
        session, "SELECT COUNT(*) FROM bess_readings_by_mode WHERE mode = ? AND date = ?",
        [(m, day) for m in MODES])
    _, hour_sizes = partition_stats(
        session, "SELECT COUNT(*) FROM bess_readings_by_mode_hour WHERE mode = ? AND date = ? AND hour = ?",
        [(m, day, h) for m in MODES for h in range(24)])
    for (device_id, _), n in by_device.items():
        print(f"  (device_id, date) = {device_id:<12} {n:>6}")
    for (mode, _), n in by_mode.items():
        print(f"  (mode, date)      = {mode:<12} {n:>6}")

    sizes = nodetool_partition_bytes()
    print(f"\n  {'Partition key':<26}{'партицій':>9}{'min':>7}{'max':>7}{'mean':>8}{'max/mean':>10}"
          f"{'max, KB*':>10}")
    for name, table, s in [("(device_id, date)", "bess_state_by_device", dev_sizes),
                           ("(mode, date)", "bess_readings_by_mode", mode_sizes),
                           ("(mode, date, hour)", "bess_readings_by_mode_hour", hour_sizes)]:
        mean = statistics.mean(s)
        max_kb = sizes.get(table, {}).get("max")
        print(f"  {name:<26}{len(s):>9}{min(s):>7}{max(s):>7}{mean:>8.0f}{max(s) / mean:>10.2f}"
              f"{(f'{max_kb / 1024:.0f}' if max_kb else '-'):>10}")
    print("  * Compacted partition maximum bytes з nodetool tablestats (після flush), "
          "округлено до бакета гістограми")

    print("\n6.2 Запит без partition key (очікувана помилка):")
    try:
        session.execute("SELECT * FROM bess_state_by_device WHERE mode = 'discharge'")
    except InvalidRequest as e:
        print(f"  InvalidRequest: {str(e).split('message=')[-1]}")

    print(f"\n6.3 Швидкість запитів (кожен повторено {repeats} разів, мс):")
    queries = [
        ("Q1 останні 10 показань BESS_006",
         "bess_state_by_device, 1 партиція",
         "SELECT * FROM bess_state_by_device WHERE device_id = ? AND date = ? LIMIT 10", ("BESS_006", day)),
        ("Q1 всі показання BESS_006 за добу",
         "bess_state_by_device, 1 партиція",
         "SELECT * FROM bess_state_by_device WHERE device_id = ? AND date = ?", ("BESS_006", day)),
        ("Q1 всі показання BESS_006 за добу",
         "bess_readings_by_mode, ALLOW FILTERING",
         "SELECT * FROM bess_readings_by_mode WHERE device_id = ? ALLOW FILTERING", ("BESS_006",)),
        ("Q2 всі discharge-записи за добу",
         "bess_readings_by_mode, 1 партиція",
         "SELECT * FROM bess_readings_by_mode WHERE mode = ? AND date = ?", ("discharge", day)),
        ("Q2 всі discharge-записи за добу",
         "bess_state_by_device, ALLOW FILTERING",
         "SELECT * FROM bess_state_by_device WHERE mode = ? ALLOW FILTERING", ("discharge",)),
        ("Q3 discharge о 18:00-19:00",
         "bess_readings_by_mode_hour, 1 партиція",
         "SELECT * FROM bess_readings_by_mode_hour WHERE mode = ? AND date = ? AND hour = ?", ("discharge", day, 18)),
        ("Q3 discharge о 18:00-19:00",
         "bess_readings_by_mode, діапазон ts",
         "SELECT * FROM bess_readings_by_mode WHERE mode = ? AND date = ? AND ts >= ? AND ts < ?",
         ("discharge", day, datetime.datetime.combine(day, datetime.time(18)),
          datetime.datetime.combine(day, datetime.time(19)))),
    ]
    print(f"  {'Запит':<34}{'Таблиця / доступ':<42}{'рядків':>7}{'mean':>8}{'p95':>8}")
    for name, access, sql, params in queries:
        mean, p95, rows = bench(session, session.prepare(sql), params, repeats)
        print(f"  {name:<34}{access:<42}{rows:>7}{mean:>8.2f}{p95:>8.2f}")

    stmt = session.prepare("SELECT * FROM bess_state_by_device WHERE device_id = ? AND date = ?")
    times = []
    for _ in range(repeats):
        start = time.perf_counter()
        rows = sum(1 for d in DEVICES for r in session.execute(stmt, (d, day)) if r.mode == "discharge")
        times.append((time.perf_counter() - start) * 1000)
    times.sort()
    print(f"  {'Q2 всі discharge-записи за добу':<34}{'bess_state_by_device, 8 партицій+фільтр':<42}"
          f"{rows:>7}{statistics.mean(times):>8.2f}{times[int(len(times) * 0.95) - 1]:>8.2f}")

def stage_subvariant_a(session, day):
    header("7. Підваріант A (аналітичний): потужність розряду BESS")
    stmt = session.prepare(
        "SELECT device_id, readings, avg_power_kw, max_power_kw FROM bess_mode_analytics "
        "WHERE mode = 'discharge' AND date = ?")
    rows = sorted(session.execute(stmt, (day,)), key=lambda r: r.max_power_kw, reverse=True)

    print(f"  {'device':<10}{'місто':<14}{'номінал, кВт':>13}{'сер. P, кВт':>13}{'max P, кВт':>12}"
          f"{'max / номінал':>15}")
    for r in rows:
        city, _, rated = DEVICES[r.device_id]
        print(f"  {r.device_id:<10}{city:<14}{rated:>13}{r.avg_power_kw:>13.1f}{r.max_power_kw:>12.1f}"
              f"{r.max_power_kw / rated:>15.2f}")

    total = sum(r.readings for r in rows)
    avg_all = sum(r.avg_power_kw * r.readings for r in rows) / total
    top = rows[0]
    print(f"\n  Середня потужність = {avg_all:.1f} кВт, Максимальна = {top.max_power_kw:.1f} кВт "
          f"(усі BESS, режим discharge)")
    by_avg = max(rows, key=lambda r: r.avg_power_kw)
    by_ratio = max(rows, key=lambda r: r.avg_power_kw / DEVICES[r.device_id][2])
    print(f"  Найвища пікова потужність: {top.device_id} ({DEVICES[top.device_id][0]}) - {top.max_power_kw:.1f} кВт")
    print(f"  Найвища середня потужність: {by_avg.device_id} ({DEVICES[by_avg.device_id][0]}) - "
          f"{by_avg.avg_power_kw:.1f} кВт")
    print(f"  Найвище використання номіналу: {by_ratio.device_id} ({DEVICES[by_ratio.device_id][0]}) - "
          f"{by_ratio.avg_power_kw / DEVICES[by_ratio.device_id][2] * 100:.0f} % в середньому")

def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--date", default="2026-10-29", type=datetime.date.fromisoformat)
    parser.add_argument("--interval", default=1, type=int, help="minutes between readings (1..60)")
    parser.add_argument("--seed", default=10, type=int)
    parser.add_argument("--repeats", default=30, type=int, help="repetitions for query timing")
    args = parser.parse_args()

    header("1. Підключення та схема")
    cluster = Cluster([args.host])
    session = cluster.connect()
    print(f"Підключено до кластера '{cluster.metadata.cluster_name}', "
          f"Cassandra {session.execute('SELECT release_version FROM system.local').one()[0]}")
    for ddl in SCHEMA:
        session.execute(ddl)
    session.set_keyspace(KEYSPACE)
    print(f"Keyspace '{KEYSPACE}' активовано, таблиці: {', '.join(cluster.metadata.keyspaces[KEYSPACE].tables)}")

    header("2. Генерація даних")
    readings = generate_day(args.date, args.interval, random.Random(args.seed))
    print(f"{len(DEVICES)} BESS x {1440 // args.interval} показань (інтервал {args.interval} хв) "
          f"за {args.date} = {len(readings)} записів")
    print("Приклад запису:", {k: str(v) for k, v in readings[len(readings) // 2].items()})

    stage_insert(session, readings)
    stage_aggregates(session, args.date, args.interval)
    stage_analysis(session, args.date)
    stage_variant_research(session, args.date, args.repeats)
    stage_subvariant_a(session, args.date)
    cluster.shutdown()

if __name__ == "__main__":
    main()
