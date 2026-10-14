import datetime
import json
import random
import sys
from pathlib import Path

DEVICES = [f"BESS_{i:03d}" for i in range(1, 9)]

SUBSTATIONS = {
    "BESS_001": (50.4501, 30.5234),
    "BESS_002": (49.8397, 24.0297),
    "BESS_003": (46.4825, 30.7233),
    "BESS_004": (48.4647, 35.0462),
    "BESS_005": (49.9935, 36.2304),
    "BESS_006": (47.8388, 35.1396),
    "BESS_007": (49.2331, 28.4682),
    "BESS_008": (50.6199, 26.2516),
}

MODES = ["frequency_regulation", "peak_shaving", "arbitrage", "backup"]
MODE_WEIGHTS = [0.4, 0.25, 0.25, 0.1]

def generate_bess_data(device_id=None, ts=None, rnd=random):
    device_id = device_id or rnd.choice(DEVICES)
    ts = ts or datetime.datetime.now(datetime.timezone.utc)
    mode = rnd.choices(MODES, MODE_WEIGHTS)[0]
    freq = round(min(50.2, max(49.8, rnd.gauss(50.0, 0.06))), 3)
    soc = round(rnd.uniform(10.0, 90.0), 1)

    if rnd.random() < 0.03:
        status = "maintenance"
    elif mode == "frequency_regulation":
        status = "discharging" if freq < 50.0 else "charging"
    elif mode == "peak_shaving":
        status = "discharging"
    elif mode == "arbitrage":
        status = rnd.choice(["charging", "discharging"])
    else:
        status = "idle"

    if status in ("idle", "maintenance"):
        power = 0.0
    else:
        magnitude = rnd.uniform(1000.0, 50000.0)
        power = magnitude if status == "discharging" else -magnitude

    voltage = round(rnd.uniform(800.0, 1500.0), 1)
    current = abs(power) * 1000 / voltage if power else 100.0
    current = round(min(5000.0, max(100.0, current)), 1)
    lat, lon = SUBSTATIONS[device_id]

    return {
        "device_id": device_id,
        "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z",
        "power_output": round(power, 1),
        "efficiency": round(rnd.uniform(85.0, 95.0), 1),
        "temperature": round(rnd.uniform(15.0, 35.0), 1),
        "voltage": voltage,
        "current": current,
        "status": status,
        "location": {"lat": lat, "lon": lon},
        "maintenance_hours": rnd.randint(5000, 20000),
        "soc": soc,
        "grid_frequency": freq,
        "mode": mode,
    }

def to_line(record):
    return json.dumps(record, separators=(",", ":"))

def main():
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 800
    out_dir = Path(__file__).resolve().parent.parent / "data"
    out_dir.mkdir(exist_ok=True)
    rnd = random.Random(42)
    start = datetime.datetime(2025, 10, 9, 12, 0, 0, tzinfo=datetime.timezone.utc)

    records = []
    for i in range(count):
        device = DEVICES[i % len(DEVICES)]
        ts = start + datetime.timedelta(seconds=5 * (i // len(DEVICES)))
        records.append(generate_bess_data(device, ts, rnd))

    lines = [to_line(r) for r in records]
    name = sys.argv[2] if len(sys.argv) > 2 else "bess_payloads.txt"
    (out_dir / name).write_text("\n".join(lines) + "\n")
    if name == "bess_payloads.txt":
        (out_dir / "bess_samples.json").write_text(
            json.dumps(records[:3], indent=2, ensure_ascii=False) + "\n")

    sizes = [len(line.encode()) for line in lines]
    print(f"records={count} avg_size={sum(sizes) / len(sizes):.1f}B "
          f"min={min(sizes)}B max={max(sizes)}B")

if __name__ == "__main__":
    main()
