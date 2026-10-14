# ЛР 1 — Kafka performance, Варіант 10 (BESS), підваріант A (Real-time)

Kafka працює в Docker: один брокер `apache/kafka:3.9.1` у режимі KRaft (без Zookeeper).
Усі тести запускаються з контейнера `client`, який підключається до мережі docker.
Так на latency не впливає VM Docker Desktop на Mac.

## Структура

```
docker-compose.yml          kafka (broker+controller) + client (CLI tools, python, tc)
docker/Dockerfile           client image: apache/kafka + iproute2 (netem) + kafka-python
lab.py                      оркестратор усіх етапів (запускається на хості, Python 3.9+, без залежностей)
scripts/gen_data.py         генератор телеметрії BESS → data/bess_payloads.txt (800 JSON-записів)
scripts/partition_strategies.py   етап 4: стратегії ключів + custom partitioner по mode
scripts/lag_monitor.py      підваріант A: consumer lag (швидкий vs повільний SCADA consumer)
scripts/alerts_e2e.py       підваріант A: end-to-end latency критичних grid_frequency алертів
results/*.csv               результати; results/REPORT_TABLES.md — готові таблиці для звіту
results/raw/*.txt           повний вивід кожної команди (для Додатку Б / скріншотів)
```

## Запуск

```bash
docker compose up -d --build          # підняти Kafka + client
python3 scripts/gen_data.py 800       # згенерувати дані (вже згенеровано)
python3 lab.py all                    # усі етапи (~30 хв), або окремо:
python3 lab.py setup | batch | suba | compression | partitions | consumer | lag | alerts | jitter | report
python3 lab.py general                # пункти загального завдання (~45 хв), підняти реєстр: docker compose --profile registry up -d
docker compose --profile registry down -v   # очищення середовища (етап 6 методички)
```

Вручну, для скріншотів:

```bash
docker compose exec client kafka-producer-perf-test.sh --topic bess-batch-test \
  --num-records 6000 --throughput 400 --payload-file /lab/data/bess_payloads.txt \
  --producer-props bootstrap.servers=kafka:19092 batch.size=8192 linger.ms=0 acks=1 --print-metrics

docker compose exec client kafka-consumer-groups.sh --bootstrap-server kafka:19092 \
  --describe --group bess-scada-slow
```

## Методика (що написати в розділі 3 звіту)

- **Дані.** 800 записів, 8 пристроїв (`BESS_001..008`), інтервал 5 с, поля варіанту
  (`soc`, `grid_frequency`, `mode`). Реальний розмір JSON зі всіма полями — ~300 байт
  (283–312 B), а не номінальні 256 байт. Записи не доповнювалися штучним padding,
  щоб не завищувати compression ratio.
- **`--payload-file`.** Його використано в усіх perf-тестах. Без цього параметра perf-test шле
  випадкові байти, які не стискаються.
- **Два режими вимірювання на кожну конфігурацію:**
  - latency — 6000 записів при номінальних 400 rec/s (target throughput варіанту);
  - throughput — 1 000 000 записів з `--throughput -1` (максимум, який витримує конфігурація).
- **Метрики латентності.** `acks=1`, latency perf-test = час від `send()` до підтвердження брокера,
  включно з очікуванням linger. p50/p95/p99 — з виводу perf-test.
- **Compression ratio** = 1 − `compression-rate-avg` (метрика продюсера). Додатково
  ratio перевірено за розміром топіку на диску (`kafka-log-dirs.sh`).
- **Jitter.** Моделюється через `tc qdisc ... netem delay X ms Y ms distribution normal`
  на інтерфейсі клієнта.
- **Обмеження.** Single broker, усе на одному ноутбуці (Docker Desktop). Абсолютні цифри
  відносні, тренди — показові.

## Загальне завдання (`python3 lab.py general`)

| Пункт | Етапи | Результати |
|---|---|---|
| 1. Producer | `linger100`, `producer` | `09_linger_0_5_50_100.csv` (медіана 3 прогонів), `10_buffer_memory.csv`, `10_max_in_flight.csv` |
| 2. Стиснення | `codecs` | `10_codecs.csv` |
| 3. Серіалізація | `serialization` (`schemas/`, Schema Registry) | `11_*.csv` |
| 4. Партиціонування | `strategies` | `12_partition_region_time.csv` |
| 5. Ресурси | `resources`, `retention` | `13_*.csv` |
| 6. Load testing | `load` | `14_load_testing.csv` |
| Профілі рекомендацій | `profiles` | `09_profiles.csv` |

Зведено в `results/REPORT_TABLES_GENERAL.md`. Тут використано 100 000 унікальних записів
(`data/bess_payloads_100k.txt`): файл на 800 записів дає дублікати у великих пакетах і завищує стиснення на 2–4 п.п.
