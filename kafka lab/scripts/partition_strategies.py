import csv
import json
from collections import Counter, defaultdict

from kafka import KafkaProducer
from kafka.partitioner.default import murmur2

BOOTSTRAP = "kafka:19092"
PAYLOAD = "/lab/data/bess_payloads.txt"
OUT = "/lab/results/04_partition_strategies.csv"
PARTITION_COUNTS = [4, 6, 8]
MODE_SHARE = {"frequency_regulation": 0.40, "peak_shaving": 0.25, "arbitrage": 0.25, "backup": 0.10}

def mode_ranges(num_partitions):
    alloc = {m: 1 for m in MODE_SHARE}
    for _ in range(num_partitions - len(alloc)):
        mode = max(MODE_SHARE, key=lambda m: MODE_SHARE[m] / alloc[m])
        alloc[mode] += 1
    ranges, start = {}, 0
    for mode in MODE_SHARE:
        ranges[mode] = (start, alloc[mode])
        start += alloc[mode]
    return ranges

def mode_aware_partitioner(key_bytes, all_partitions, available_partitions):
    mode, device_id = key_bytes.decode().split("|", 1)
    start, count = mode_ranges(len(all_partitions))[mode]
    suffix = device_id.rsplit("_", 1)[-1]
    slot = int(suffix) if suffix.isdigit() else murmur2(device_id.encode()) & 0x7FFFFFFF
    return all_partitions[start + slot % count]

def key_for(strategy, rec):
    if strategy == "no_key":
        return None
    if strategy == "key_device_id":
        return rec["device_id"].encode()
    if strategy == "key_mode":
        return rec["mode"].encode()
    return f"{rec['mode']}|{rec['device_id']}".encode()

def run(strategy, topic, records, lines):
    kwargs = {"partitioner": mode_aware_partitioner} if strategy == "custom_mode_aware" else {}
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, linger_ms=5, batch_size=65536, **kwargs)
    futures = [(rec["mode"], producer.send(topic, key=key_for(strategy, rec), value=line))
               for rec, line in zip(records, lines)]
    producer.flush()
    counts, modes = Counter(), defaultdict(set)
    for mode, fut in futures:
        partition = fut.get(timeout=30).partition
        counts[partition] += 1
        modes[partition].add(mode)
    producer.close()
    return counts, modes

def main():
    with open(PAYLOAD, "rb") as f:
        lines = [line.rstrip(b"\n") for line in f if line.strip()]
    records = [json.loads(line) for line in lines]

    counts, _ = run("key_device_id", "bess-main", records, lines)
    print(f"bess-main filled with {sum(counts.values())} records, per partition: {dict(sorted(counts.items()))}")

    rows = []
    for n in PARTITION_COUNTS:
        topic = f"bess-part-{n}"
        for strategy in ["no_key", "key_device_id", "key_mode", "key_mode_device", "custom_mode_aware"]:
            counts, modes = run(strategy, topic, records, lines)
            per_partition = [counts.get(p, 0) for p in range(n)]
            avg = sum(per_partition) / n
            row = {
                "partitions": n,
                "strategy": strategy,
                "used_partitions": sum(1 for c in per_partition if c),
                "imbalance": round(max(per_partition) / avg, 2),
                "max_modes_in_partition": max((len(m) for m in modes.values()), default=0),
                "counts": " / ".join(str(c) for c in per_partition),
            }
            rows.append(row)
            print(f"{topic:12} {strategy:18} used={row['used_partitions']}/{n} "
                  f"imbalance={row['imbalance']:<5} modes/partition<={row['max_modes_in_partition']} "
                  f"[{row['counts']}]")
        if n in (6, 8):
            print(f"  custom ranges for {n} partitions: {mode_ranges(n)}")

    with open(OUT, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"saved {OUT}")

if __name__ == "__main__":
    main()
