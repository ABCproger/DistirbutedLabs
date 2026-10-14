import copy
import csv
import datetime
import gc
import io
import json
import math
import statistics
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.request

import fastavro
from google.protobuf.internal import api_implementation
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

BOOTSTRAP, REGISTRY = "kafka:19092", "http://schema-registry:8081"
ROUNDS, BENCH_RECORDS, MESSAGES = 100, 800, 100_000
FLOATS = ["power_output", "efficiency", "temperature", "voltage", "current", "soc", "grid_frequency"]

subprocess.run([sys.executable, "-m", "grpc_tools.protoc", "-I/lab/schemas", "--python_out=/tmp",
                "/lab/schemas/bess.proto"], check=True)
sys.path.insert(0, "/tmp")
import bess_pb2 as pb

PROTO_SRC = open("/lab/schemas/bess.proto").read()
AVRO_DICT = json.load(open("/lab/schemas/bess.avsc"))
AVRO = fastavro.parse_schema(copy.deepcopy(AVRO_DICT))

def registry(method, path, body=None):
    req = urllib.request.Request(REGISTRY + path, method=method,
                                 data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read())

def register():
    avro_id = registry("POST", "/subjects/bess-avro-value/versions", {"schema": json.dumps(AVRO_DICT)})["id"]
    proto_id = registry("POST", "/subjects/bess-protobuf-value/versions",
                        {"schemaType": "PROTOBUF", "schema": PROTO_SRC})["id"]
    print(f"registered: bess-avro-value id={avro_id}, bess-protobuf-value id={proto_id}")
    print("subjects:", registry("GET", "/subjects"), "compatibility:", registry("GET", "/config"))
    rows = []
    for title, field in [("new field with default", {"name": "cycle_count", "type": "int", "default": 0}),
                         ("new field without default", {"name": "cycle_count", "type": "int"})]:
        changed = copy.deepcopy(AVRO_DICT)
        changed["fields"].append(field)
        res = registry("POST", "/compatibility/subjects/bess-avro-value/versions/latest",
                       {"schema": json.dumps(changed)})
        rows.append({"change": title, "is_compatible": res["is_compatible"]})
        print(f"schema evolution: {title}: is_compatible={res['is_compatible']}")
    write("/lab/results/11_schema_evolution.csv", rows)
    return avro_id, proto_id

def make_codecs(avro_id, proto_id):
    avro_head = struct.pack(">bI", 0, avro_id)
    proto_head = struct.pack(">bI", 0, proto_id) + b"\x00"

    def json_enc(r):
        return json.dumps(r, separators=(",", ":")).encode()

    def avro_enc(r):
        buf = io.BytesIO()
        buf.write(avro_head)
        fastavro.schemaless_writer(buf, AVRO, r)
        return buf.getvalue()

    def avro_dec(b):
        buf = io.BytesIO(b)
        buf.seek(5)
        return fastavro.schemaless_reader(buf, AVRO, None)

    def proto_enc(r):
        return proto_head + pb.BessTelemetry(**r).SerializeToString()

    def proto_dec(b):
        msg = pb.BessTelemetry()
        msg.ParseFromString(b[6:])
        return {"device_id": msg.device_id, "timestamp": msg.timestamp, "power_output": msg.power_output,
                "efficiency": msg.efficiency, "temperature": msg.temperature, "voltage": msg.voltage,
                "current": msg.current, "status": msg.status,
                "location": {"lat": msg.location.lat, "lon": msg.location.lon},
                "maintenance_hours": msg.maintenance_hours, "soc": msg.soc,
                "grid_frequency": msg.grid_frequency, "mode": msg.mode}

    return {"json": (json_enc, json.loads), "avro": (avro_enc, avro_dec), "protobuf": (proto_enc, proto_dec)}

def load_records():
    base = [json.loads(line) for line in open("/lab/data/bess_payloads_100k.txt")]
    typed = []
    for rec in base:
        rec = dict(rec)
        ts = datetime.datetime.fromisoformat(rec["timestamp"].replace("Z", "+00:00"))
        rec["timestamp"] = round(ts.timestamp() * 1000)
        typed.append(rec)
    proto = [dict(r, status=r["status"].upper(), mode=r["mode"].upper()) for r in typed]
    return {"json": base, "avro": typed, "protobuf": proto}

def bench(fn, items):
    for item in items:
        fn(item)
    means, single = [], []
    gc.disable()
    for _ in range(ROUNDS):
        t0 = time.perf_counter_ns()
        for item in items:
            fn(item)
        means.append((time.perf_counter_ns() - t0) / len(items) / 1000)
    for _ in range(10):
        for item in items:
            t0 = time.perf_counter_ns()
            fn(item)
            single.append((time.perf_counter_ns() - t0) / 1000)
    gc.enable()
    single.sort()
    return statistics.median(means), single[int(.95 * len(single))], single[int(.99 * len(single))]

def same(a, b, fmt):
    for key, val in a.items():
        got = b[key]
        if key in FLOATS and fmt != "json":
            if not math.isclose(val, got, rel_tol=1e-6):
                return False
        elif key == "timestamp" and fmt == "avro":
            if round(got.timestamp() * 1000) != val:
                return False
        elif key in ("status", "mode") and fmt == "protobuf":
            if getattr(pb, val) != got:
                return False
        elif val != got:
            return False
    return True

def round_trip(admin, fmt, compression, encoded, records, decode):
    topic = f"bess-serde-{fmt}-{compression}"
    if topic in admin.list_topics():
        admin.delete_topics([topic])
        time.sleep(3)
    admin.create_topics([NewTopic(topic, 1, 1)])
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, batch_size=65536, linger_ms=10, acks=1,
                             compression_type=None if compression == "none" else compression)
    for i in range(MESSAGES):
        producer.send(topic, encoded[i % len(encoded)])
    producer.flush()
    producer.close()
    info = admin.describe_log_dirs()
    size = sum(p[1] for d in info.log_dirs for t in d[2] if t[0] == topic for p in t[1])

    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest")
    tp = TopicPartition(topic, 0)
    consumer.assign([tp])
    consumer.seek_to_beginning(tp)
    seen = ok = 0
    deadline = time.time() + 120
    while seen < MESSAGES and time.time() < deadline:
        for msgs in consumer.poll(timeout_ms=500).values():
            for msg in msgs:
                ok += same(records[msg.offset % len(records)], decode(msg.value), fmt)
                seen += 1
    consumer.close()
    return size, seen, ok

def write(path, rows):
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

def main():
    print(f"protobuf implementation: {api_implementation.Type()}, fastavro {fastavro.__version__}")
    codecs = make_codecs(*register())
    data = load_records()
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    rows = []
    for fmt, (enc, dec) in codecs.items():
        records = data[fmt]
        encoded = [enc(r) for r in records]
        ser, ser95, ser99 = bench(enc, records[:BENCH_RECORDS])
        des, des95, des99 = bench(dec, encoded[:BENCH_RECORDS])
        row = {"format": fmt, "size_avg_b": round(statistics.mean(map(len, encoded)), 1),
               "size_min_b": min(map(len, encoded)), "size_max_b": max(map(len, encoded)),
               "ser_us": round(ser, 2), "ser_p95_us": round(ser95, 2), "ser_p99_us": round(ser99, 2),
               "deser_us": round(des, 2), "deser_p95_us": round(des95, 2), "deser_p99_us": round(des99, 2)}
        for comp in ("none", "lz4"):
            size, seen, ok = round_trip(admin, fmt, comp, encoded, records, dec)
            row[f"topic_{comp}_b_per_msg"] = round(size / MESSAGES, 1)
            row[f"decoded_ok_{comp}"] = f"{ok}/{MESSAGES}"
        rows.append(row)
        print(row)
    write("/lab/results/11_serialization.csv", rows)

if __name__ == "__main__":
    main()
