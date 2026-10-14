import csv
import multiprocessing as mp
import subprocess
import sys
import time

sys.path.insert(0, "/lab/scripts")
from gen_data import DEVICES, generate_bess_data, to_line

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition

BOOTSTRAP = "kafka:19092"
TOPIC = "bess-main"
RATE, DURATION_S = 400, 20
SCENARIOS = [("bess-scada-fast", 0.0), ("bess-scada-slow", 0.004)]

def consumer_proc(group, processing_s, ready, stop):
    consumer = KafkaConsumer(TOPIC, bootstrap_servers=BOOTSTRAP, group_id=group,
                             auto_offset_reset="latest", enable_auto_commit=True,
                             auto_commit_interval_ms=500, max_poll_records=100)
    while not consumer.assignment():
        consumer.poll(timeout_ms=200)
    consumer.seek_to_end()
    for tp in consumer.assignment():
        consumer.position(tp)
    consumer.commit()
    ready.set()
    while not stop.is_set():
        for _, msgs in consumer.poll(timeout_ms=200).items():
            for _ in msgs:
                if processing_s:
                    time.sleep(processing_s)
    consumer.commit()
    consumer.close()

def producer_proc(done):
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, linger_ms=0, batch_size=8192)
    start = time.time()
    for i in range(RATE * DURATION_S):
        target = start + i / RATE
        delay = target - time.time()
        if delay > 0:
            time.sleep(delay)
        rec = generate_bess_data(DEVICES[i % len(DEVICES)])
        producer.send(TOPIC, key=rec["device_id"].encode(), value=to_line(rec).encode())
    producer.flush()
    producer.close()
    done.set()

def lag(admin, probe, group, partitions):
    committed = admin.list_consumer_group_offsets(group)
    ends = probe.end_offsets(partitions)
    return sum(ends[tp] - (committed[tp].offset if tp in committed and committed[tp].offset >= 0 else ends[tp])
               for tp in partitions)

def main():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    probe = KafkaConsumer(bootstrap_servers=BOOTSTRAP)
    partitions = [TopicPartition(TOPIC, p) for p in sorted(probe.partitions_for_topic(TOPIC))]
    series, summary = [], []

    for group, processing_s in SCENARIOS:
        ready, stop, done = mp.Event(), mp.Event(), mp.Event()
        cons = mp.Process(target=consumer_proc, args=(group, processing_s, ready, stop))
        cons.start()
        ready.wait(60)
        prod = mp.Process(target=producer_proc, args=(done,))
        t0 = time.time()
        prod.start()

        peak, drained_at, described = 0, None, False
        while True:
            t = time.time() - t0
            value = lag(admin, probe, group, partitions)
            series.append({"group": group, "t_s": round(t, 1), "lag": value})
            peak = max(peak, value)
            if not described and t >= DURATION_S - 2:
                out = subprocess.run(["kafka-consumer-groups.sh", "--bootstrap-server", BOOTSTRAP,
                                      "--describe", "--group", group], capture_output=True, text=True)
                with open(f"/lab/results/raw/lag_describe_{group}.txt", "w") as f:
                    f.write(out.stdout + out.stderr)
                print(f"--- kafka-consumer-groups --describe {group} at t={t:.1f}s ---\n{out.stdout}")
                described = True
            if done.is_set() and value == 0:
                drained_at = round(t, 1)
                break
            if t > DURATION_S + 60:
                break
            time.sleep(0.5)

        stop.set()
        prod.join()
        cons.join(30)
        capacity = "unbounded" if not processing_s else f"~{int(1 / processing_s)} rec/s"
        summary.append({"group": group, "consumer_capacity": capacity, "producer_rate": f"{RATE} rec/s",
                        "max_lag": peak, "drained_at_s": drained_at if drained_at is not None else "not drained",
                        "producer_duration_s": DURATION_S})
        print(f"{group}: max lag={peak}, lag reached 0 at t={drained_at}s")

    for name, rows in [("08_lag.csv", series), ("08_lag_summary.csv", summary)]:
        with open(f"/lab/results/{name}", "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    print("saved /lab/results/08_lag.csv, /lab/results/08_lag_summary.csv")

if __name__ == "__main__":
    main()
