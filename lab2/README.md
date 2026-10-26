# ЛР 2 — Основи Cassandra, Варіант 10 (BESS), підваріант A (Аналітичний)

Cassandra 4.1 у Docker (один вузол, `SimpleStrategy`, RF=1). Python-скрипт запускається на хості.

## Структура

```
docker-compose.yml     Cassandra 4.1, порт 9042
lab.py                 схема, генерація, вставка, аналіз, дослідження варіанту, підваріант A
cql/01_keyspace.cql    створення keyspace (скрін для звіту)
cql/02_queries.cql     запити для скрінів у cqlsh
cql/03_manual_insert.cql  ручні INSERT і BEGIN UNLOGGED BATCH з cqlsh (вивід: results/manual_insert_output.txt)
results/run_output.txt повний вивід lab.py
```

## Запуск

```bash
docker compose up -d                                   # ~1 хв до стану healthy
python3 -m venv .venv && .venv/bin/pip install cassandra-driver
.venv/bin/python lab.py                                # дата 2026-10-29, інтервал 1 хв
.venv/bin/python lab.py --interval 5 --date 2026-10-30 # інші параметри

docker exec -it cassandra cqlsh                        # інтерактивно, для скрінів
docker exec cassandra cqlsh -f /lab/cql/01_keyspace.cql
docker exec cassandra cqlsh -f /lab/cql/03_manual_insert.cql   # ручна вставка + UNLOGGED BATCH (завдання 4), дата 2026-10-28
docker exec cassandra nodetool tablestats bess_monitoring

docker compose down -v                                 # прибрати все
```

## Схема (keyspace `bess_monitoring`)

| Таблиця | Partition key | Clustering key | Призначення |
|---|---|---|---|
| `bess_state_by_device` | `(device_id, date)` | `ts DESC` | оперативні показання: SOC, потужність, напруга, струм, температура, частота мережі, режим |
| `bess_readings_by_mode` | `(mode, date)` | `ts DESC, device_id` | ті самі показання, згруповані за режимом charge/discharge/standby |
| `bess_daily_balance` | `date` | `device_id` | денний баланс: заряджено/віддано кВт·год, SOC min/max, цикли |
| `bess_mode_analytics` | `mode` | `date DESC, device_id` | аналітика за режимами: час у режимі, енергія, середня/макс потужність |
| `bess_readings_by_mode_hour` | `(mode, date, hour)` | `ts DESC, device_id` | експериментальна: ключ за режимом з годинним бакетом |

Потужність `power_kw`: `> 0` означає розряд (віддача в мережу), `< 0` означає заряд.
