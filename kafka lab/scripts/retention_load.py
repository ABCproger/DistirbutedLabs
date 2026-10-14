import json
import sys
import time

from kafka import KafkaProducer

topic, total, rate = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
lines = [line.strip().encode() for line in open("/lab/data/bess_payloads.txt")]
keys = [json.loads(line)["device_id"].encode() for line in lines]
producer = KafkaProducer(bootstrap_servers="kafka:19092", batch_size=65536, linger_ms=10, acks=1)
start = time.time()
for i in range(total):
    if i % 200 == 0:
        delay = start + i / rate - time.time()
        if delay > 0:
            time.sleep(delay)
    producer.send(topic, key=keys[i % len(keys)], value=lines[i % len(lines)])
producer.flush()
print(f"sent {total} records in {time.time() - start:.1f} s")
