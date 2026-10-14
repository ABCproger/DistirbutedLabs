import csv
import datetime
import json
import statistics
from collections import Counter, defaultdict

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.partitioner.default import murmur2

BOOTSTRAP, PARTITIONS, WINDOW_S = "kafka:19092", 6, 60
REGION = {"BESS_001": "center", "BESS_007": "center", "BESS_002": "west", "BESS_008": "west",
          "BESS_003": "south", "BESS_006": "south", "BESS_004": "east", "BESS_005": "east"}
REGION_RANGE = {"center": (0, 2), "east": (2, 2), "south": (4, 1), "west": (5, 1)}

def hash_partition(text):
    return (murmur2(text.encode()) & 0x7FFFFFFF) % PARTITIONS

def window(rec):
    ts = datetime.datetime.fromisoformat(rec["timestamp"].replace("Z", "+00:00"))
    return int(ts.timestamp()) // WINDOW_S

def custom_region(rec):
    region = REGION[rec["device_id"]]
    start, count = REGION_RANGE[region]
    members = sorted(d for d, r in REGION.items() if r == region)
    return start + members.index(rec["device_id"]) % count

STRATEGIES = {
    "key_device_id": lambda r: hash_partition(r["device_id"]),
    "key_region": lambda r: hash_partition(REGION[r["device_id"]]),
    "custom_region": custom_region,
    "key_time_window": lambda r: window(r) % PARTITIONS,
    "time_and_device": lambda r: hash_partition(f"{window(r)}|{r['device_id']}"),
}

def main():
    records = [json.loads(line) for line in open("/lab/data/bess_payloads.txt")]
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    rows = []
    for name, choose in STRATEGIES.items():
        topic = f"bess-strategy-{name.replace('_', '-')}"
        if topic not in admin.list_topics():
            admin.create_topics([NewTopic(topic, PARTITIONS, 1)])
        producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, linger_ms=5)
        sent = [(r, producer.send(topic, key=r["device_id"].encode(), partition=choose(r),
                                  value=json.dumps(r).encode())) for r in records]
        producer.flush()
        counts, regions, devices, minutes = Counter(), defaultdict(set), defaultdict(set), defaultdict(Counter)
        for rec, fut in sent:
            part = fut.get(timeout=30).partition
            counts[part] += 1
            regions[part].add(REGION[rec["device_id"]])
            devices[rec["device_id"]].add(part)
            minutes[window(rec)][part] += 1
        producer.close()
        row = {
            "strategy": name, "used_partitions": len(counts),
            "imbalance": round(max(counts.values()) / (len(records) / PARTITIONS), 2),
            "hottest_in_minute_pct": round(100 * statistics.mean(
                max(c.values()) / sum(c.values()) for c in minutes.values())),
            "regions_per_partition_max": max(map(len, regions.values())),
            "partitions_per_device_max": max(map(len, devices.values())),
            "partitions_per_window_avg": round(statistics.mean(len(c) for c in minutes.values()), 1),
            "counts": " / ".join(str(counts[p]) for p in range(PARTITIONS)),
        }
        rows.append(row)
        print(f"{name:<16} used={row['used_partitions']} imbalance={row['imbalance']:<5} "
              f"hottest/min={row['hottest_in_minute_pct']}% regions/part={row['regions_per_partition_max']} "
              f"parts/device={row['partitions_per_device_max']} [{row['counts']}]")
    with open("/lab/results/12_partition_region_time.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

if __name__ == "__main__":
    main()
