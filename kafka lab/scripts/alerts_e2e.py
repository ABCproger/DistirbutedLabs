import csv
import multiprocessing as mp
import statistics
import sys
import time
import uuid

sys.path.insert(0, "/lab/scripts")
from gen_data import DEVICES, generate_bess_data, to_line

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP = "kafka:19092"
TOPIC = "bess-realtime"
RATE, DURATION_S = 400, 15
ALERT_HZ = 0.1
CONFIGS = [(8192, 0), (8192, 1), (8192, 5), (16384, 0), (65536, 10), (262144, 50)]

def pct(values, q):
    if not values:
        return ""
    values = sorted(values)
    return round(values[min(len(values) - 1, int(q * len(values)))], 2)

def consumer_proc(expected, ready, results):
    consumer = KafkaConsumer(TOPIC, bootstrap_servers=BOOTSTRAP, group_id=f"alerts-{uuid.uuid4().hex[:8]}",
                             auto_offset_reset="latest", fetch_max_wait_ms=100, enable_auto_commit=False)
    while not consumer.assignment():
        consumer.poll(timeout_ms=200)
    consumer.seek_to_end()
    for tp in consumer.assignment():
        consumer.position(tp)
    ready.set()
    all_lat, alert_lat, seen = [], [], 0
    deadline = time.time() + DURATION_S + 30
    while seen < expected and time.time() < deadline:
        for _, msgs in consumer.poll(timeout_ms=100).items():
            now = time.time_ns()
            for msg in msgs:
                headers = dict(msg.headers)
                latency_ms = (now - int(headers["sent_ns"])) / 1e6
                all_lat.append(latency_ms)
                if headers.get("alert") == b"1":
                    alert_lat.append(latency_ms)
                seen += 1
    consumer.close()
    results.put((all_lat, alert_lat))

def run(batch, linger):
    expected = RATE * DURATION_S
    ready, results = mp.Event(), mp.Queue()
    cons = mp.Process(target=consumer_proc, args=(expected, ready, results))
    cons.start()
    ready.wait(60)
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, batch_size=batch, linger_ms=linger, acks=1)
    start = time.time()
    for i in range(expected):
        delay = start + i / RATE - time.time()
        if delay > 0:
            time.sleep(delay)
        rec = generate_bess_data(DEVICES[i % len(DEVICES)])
        alert = abs(rec["grid_frequency"] - 50.0) >= ALERT_HZ
        producer.send(TOPIC, key=rec["device_id"].encode(), value=to_line(rec).encode(),
                      headers=[("sent_ns", str(time.time_ns()).encode()), ("alert", b"1" if alert else b"0")])
    producer.flush()
    producer.close()
    all_lat, alert_lat = results.get(timeout=60)
    cons.join(10)
    return {
        "batch_size": batch, "linger_ms": linger, "records": len(all_lat), "alerts": len(alert_lat),
        "e2e_p50_ms": pct(all_lat, 0.50), "e2e_p95_ms": pct(all_lat, 0.95), "e2e_p99_ms": pct(all_lat, 0.99),
        "alert_p50_ms": pct(alert_lat, 0.50), "alert_p95_ms": pct(alert_lat, 0.95),
        "alert_max_ms": round(max(alert_lat), 2) if alert_lat else "",
        "alerts_under_5ms_pct": round(100 * sum(1 for x in alert_lat if x < 5) / len(alert_lat), 1)
        if alert_lat else "",
        "e2e_mean_ms": round(statistics.mean(all_lat), 2) if all_lat else "",
    }

def main():
    rows = []
    for batch, linger in CONFIGS:
        row = run(batch, linger)
        rows.append(row)
        print(f"batch={batch:<7} linger={linger:<3} records={row['records']} alerts={row['alerts']} "
              f"e2e p50={row['e2e_p50_ms']} p95={row['e2e_p95_ms']} | alert p50={row['alert_p50_ms']} "
              f"p95={row['alert_p95_ms']} <5ms={row['alerts_under_5ms_pct']}%")
    with open("/lab/results/07_alerts_e2e.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print("saved /lab/results/07_alerts_e2e.csv")

if __name__ == "__main__":
    main()
