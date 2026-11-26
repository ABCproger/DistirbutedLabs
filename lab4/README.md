# ЛР 4 — Потокова обробка енергетичних даних з транзакційною семантикою (Kafka Streams + Cassandra)
## Варіант 10 «Системи накопичення енергії (BESS)», підваріант A «Tumbling Windows (1 хв) + Event Sourcing»

Kafka Streams-додаток (Java 17, Kafka Streams 3.9.1, `processing.guarantee=exactly_once_v2`) обробляє
телеметрію 25 батарейних систем (1 вимір/с), рахує хвилинні показники виконання частотного регулювання,
виявляє аномалії в реальному часі, веде журнал подій (Event Sourcing) і стан здоров'я батарей (SoH).
Результати потрапляють у Cassandra 4.1 через окремий sink-споживач (`read_committed`, ручний коміт).
Оркестратор `lab.py` проводить експерименти з відмовами та порівнянням семантик і збирає таблиці для звіту.

> **Припущення.** У ЛР 1–3 виконувався підваріант A, тому й тут обрано підваріант A
> (Tumbling Windows 1 хв + Event Sourcing). Якщо потрібен інший — див. «Що змінити для Б/В» наприкінці.

## Що вимагає методичка

**Загальні завдання (с. 4):**
1. Kafka Streams-додаток для обробки енергетичної телеметрії.
2. Stateful-операції: агрегації, windowing, join.
3. Exactly-once семантика для транзакційної консистентності.
4. Виявлення аномалій у реальному часі.
5. Інтеграція з Cassandra для агрегатів і аномалій.
6. Тест відмовостійкості при збоях.
7. Порівняння продуктивності з at-least-once та at-most-once.
8. Dashboard для візуалізації результатів.

**Варіант 10 (с. 24–25):** 25 батарейних систем (1–50 МВт), частота — кожну секунду, ~25 msg/s;
дані `bess_id, soc, power_charge_discharge, voltage, current, temperature, available_capacity,
cycle_count, grid_frequency`.

**Підваріант A:** 1) 1-хвилинні вікна для frequency response performance; 2) розрахунок `response_time`,
`regulation_accuracy`, `throughput`; 3) Event Store для ancillary services settlement; 4) replay для
performance verification; 5) події `FREQUENCY_EVENT`, `RESPONSE_EXECUTED`, `CYCLE_COMPLETED`;
6) state для battery health tracking (SoH); 7) API для grid operator queries.
Таблиці Cassandra: `bess_event_log`, `battery_health_state`.

**Загальні вимоги (с. 25–26):** producer з реалістичними даними; consumer з manual commit і
`isolation.level=read_committed`; windowing згідно з підваріантом; state store («Faust Table») для стану між
вікнами; транзакції одним із механізмів (тут Event Sourcing); мінімум 2–3 таблиці Cassandra.

У тексті методички немає окремих розділів «Хід роботи», «Зміст звіту» чи «Контрольні питання», тому
чек-лист нижче побудовано за завданнями 1–8, підваріантом A і загальними вимогами.
«Faust Table» — це Python-бібліотека Faust; у Kafka Streams її відповідник — persistent `KeyValueStore`
(RocksDB + changelog-топік). Саме так зберігаються стани `fr-device-state` і `battery-health-store`.

## Архітектура

```
 BessProducer (tools)                       StreamsApp (bess4-streams), exactly_once_v2
 25 BESS × 1 Гц, JSON ──▶ bess-telemetry ──▶ parse (map) ─▶ leftJoin GlobalKTable bess-registry ─▶ validate
                          (4 партиції,            │                                                  │
                           key = bess_id)         │ invalid ──────────────────────────────▶ bess-telemetry-dlq
                                                  ▼ valid
                                   FrequencyResponseProcessor (state store fr-device-state, RocksDB + changelog)
                                   droop-уставка, частотні епізоди, час відгуку, цикли, аномалії (правила + Z-score)
                                        │ події (flatMapValues)                │ анотовані виміри
                                        ▼                                      ▼
                                   bess-events  (Event Store,       groupByKey → TimeWindows 1 хв, grace 5 с
                                   retention = ∞, append-only)      → aggregate (fr-1m-store) → suppress до закриття
                                        │                                      ▼
                    stream(bess-events) → groupByKey → aggregate          bess-fr-1m
                    HealthState::apply (battery-health-store) → bess-health-state (compacted)
                                        │
 CassandraSinkApp (bess4-sink): read_committed, enable.auto.commit=false, commitSync після запису батча
        ├─ bess-events       → bess_event_log + bess_events_by_type
        ├─ bess-fr-1m        → freq_response_1m
        ├─ bess-health-state → battery_health_state
        └─ HTTP API + dashboard: http://localhost:8080
```

### Чому exactly-once лишається наскрізним, хоча Cassandra не бере участі в транзакції Kafka

- Усередині Kafka все атомарне: читання вхідного офсету, оновлення state store (changelog), запис у
  `bess-events`, `bess-fr-1m`, `bess-health-state` та коміт офсетів — одна транзакція
  (`exactly_once_v2`). Після `kill -9` незакомічена транзакція скасовується, стан відновлюється з changelog,
  вхід перечитується з останнього закоміченого офсету.
- Прямий запис у Cassandra з процесора зробив би її побічним ефектом поза транзакцією: після збою запис
  повторився б, а оновлення, які Kafka відкотила, лишилися б у Cassandra. Тому обрано стратегію
  «Kafka Connect» із розділу 5.2 методички: Streams пише лише в Kafka, а окремий sink читає вихідні топіки
  з `isolation.level=read_committed` (бачить тільки закомічені транзакції) і комітить офсети вручну
  **після** підтвердження Cassandra. Це at-least-once доставка в Cassandra.
- At-least-once + **ідемпотентні upsert'и** = ефективно exactly-once. Ключі рядків детерміновані:
  вікно — `(bess_id, day, window_start)`, подія — `(bess_id, day, event_ts, event_id)`, де
  `event_id = bess_id|ts|type[|rule]`, стан — `bess_id`. Повторний запис дає той самий рядок з тими самими
  значеннями. Окремий Kafka Connect не використано, щоб не додавати ще один JVM-сервіс у VM на 8 ГБ;
  sink — це ~150 рядків коду з тими самими гарантіями (повтори з backoff, коміт лише після успіху).
- `suppress(untilWindowCloses)` дає рівно один фінальний запис на вікно, тож у Cassandra потрапляє
  остаточний результат, а не потік проміжних оновлень.
- Null-значення не прив'язуються до prepared statement (unset), тому tombstones не створюються (урок ЛР3).

### Event Sourcing (підваріант A)

- Джерело правди — топік `bess-events` (append-only, `retention.ms=-1`) і його копія `bess_event_log`.
- `battery_health_state` ніхто не пише напряму: це проєкція, `HealthState.apply` по всіх подіях пристрою.
  Та сама функція працює в Streams (KTable `battery-health-store`), у `Verifier replay`
  (replay з Kafka і з Cassandra) і в HTTP `/api/replay` (стан на будь-який момент у минулому).
- `apply` не залежить від порядку подій з однаковою міткою часу, тому replay з Kafka (порядок офсетів) і з
  Cassandra (порядок кластеризації) дає бітово однаковий SoH — це й є performance/settlement verification.
- Модель SoH: базове значення з лічильника BMS (20 % деградації за 6000 еквівалентних повних циклів)
  береться з поля `cycles_before` першої події пристрою (будь-якого типу),
  далі кожен `CYCLE_COMPLETED` зменшує SoH на `DoD × 20/6000 %`, з коефіцієнтом температурного стресу
  ×2 на кожні 10 °C понад 25 °C.

### Розрахунки у хвилинних вікнах

| Поле `freq_response_1m` | Що означає |
|---|---|
| `samples`, `fr_samples` | throughput у повідомленнях: вимірів за хвилину (очікувано 60) і з них у режимі frequency_regulation |
| `energy_charged/discharged/throughput_kwh` | throughput енергії: Σ\|P\|·1 с / 3600 |
| `regulation_accuracy_pct` | точність регулювання (PJM-подібна): 100·(1 − mean(\|P − P_exp\| / P_rated)) по FR-вимірах |
| `responses`, `avg/max_response_ms` | час відгуку: від початку частотного епізоду (\|Δf\| ≥ 100 мГц) до моменту, коли BESS видає ≥ 90 % потрібної потужності з правильним знаком |
| `freq_events`, `anomalies` | кількість частотних епізодів і аномалій у вікні |
| `avg/min/max_power_kw`, `avg/min/max_freq`, `soc_end`, `max_temp` | базові агрегати |

`P_exp` — droop-уставка (як у FCR): мертва зона ±20 мГц, повна потужність при |Δf| = 200 мГц,
розряд при зниженні частоти, заряд при підвищенні.

### Виявлення аномалій (FrequencyResponseProcessor)

| Правило | Умова | Тип |
|---|---|---|
| `FREQUENCY_EVENT` (severity critical) | частота < 49.8 або > 50.2 Гц (розділ 6.2 методички) | правило |
| `RESPONSE_TIMEOUT` | немає відгуку 90 % потужності за 10 с від початку епізоду | правило |
| `POWER_JUMP` | зміна потужності > 50 % номіналу за ≤ 1 с поза частотним епізодом (розділ 6.2) | правило |
| `TEMP_HIGH` | температура > 45 °C | правило |
| `SOC_LIMIT` | SoC ≤ 7 % або ≥ 93 % | правило |
| `VOLTAGE_RANGE` | напруга поза ±10 % номіналу | правило |
| `ZSCORE_TEMPERATURE`, `ZSCORE_VOLTAGE` | \|Z\| > 3 відносно running mean/std (алгоритм Велфорда, після 120 вимірів), розділ 6.1 | статистика |

Для кожного правила діє cool-down 60 с, щоб тривале відхилення давало одну тривогу на хвилину.

### Дані (BessSimulator, детермінований)

25 BESS (`BESS_001..025`, 1–50 МВт, ємність 1–2 год), 1 вимір/с, усі поля варіанта + `timestamp`, `mode`,
`status`, `seq`. Спільна частота мережі: шум Орнштейна–Уленбека + частотні події кожні 2–5 хв
(провали до 49.74–49.89 Гц, частина нижче 49.8 Гц, ~20 % — сплески вгору). Режими: 16 пристроїв —
frequency_regulation (droop з мертвим часом 1–3 с і інерцією), 5 — arbitrage, 3 — peak_shaving, 1 — backup.
Вбудовані несправності (повторюються кожні 30 хв часу подій): BESS_005 — аварійне відключення інвертора
(стрибок потужності), BESS_009 — просідання напруги на 15 %, BESS_017 — перегрів до ~47 °C,
BESS_013 — повільний відгук (> 10 с), BESS_021 — недовидача (70 % уставки); 0.2 % зіпсованих записів
(обірваний JSON, відсутнє поле, SoC 140 %) → DLQ. Той самий seed і `t0` завжди дають ті самі записи,
тому Verifier заново рахує очікувану кількість вимірів у кожному вікні й порівнює прогони з еталоном.

### Схема Cassandra (`cql/bess_stream.cql`)

| Таблиця | Primary key | Обґрунтування |
|---|---|---|
| `bess_event_log` (обов'язкова) | `((bess_id, day), event_ts, event_id)` ASC | журнал подій пристрою за добу; хронологічний порядок для replay; детермінований `event_id` → ідемпотентність; без TTL (розрахунки); TWCS |
| `battery_health_state` (обов'язкова) | `(bess_id)` | поточний знімок проєкції, 25 рядків; часті перезаписи → LCS |
| `freq_response_1m` | `((bess_id, day), window_start)` DESC | 1 440 рядків/добу на партицію (bucketing з ЛР3); «останні N хвилин» — один запит; TTL 30 днів (розділ 5.1) |
| `bess_events_by_type` | `((event_type, day), event_ts, bess_id, event_id)` DESC | запит оператора «усі аномалії/частотні події парку за період» без ALLOW FILTERING; TTL 90 днів (розділ 5.1) |

## Структура

```
docker-compose.yml          kafka (KRaft) + cassandra (1 вузол) + streams + sink(API) + tools
app/Dockerfile              multi-stage: maven:3.9-eclipse-temurin-17 → eclipse-temurin:17-jre (+procps)
app/pom.xml                 kafka-streams 3.9.1, java-driver-core 4.17.0, jackson 2.17.2, slf4j-simple
app/run.sh                  java -cp "/app/app.jar:/app/lib/*" <MainClass> ...
app/src/main/java/ua/lab4/bess/
  StreamsApp.java           топологія Kafka Streams, конфіг EOS, статистика/метрики, лог відновлення стану
  FrequencyResponseProcessor.java  stateful-процесор: частотний відгук, цикли, аномалії (правила + Z-score)
  BessSimulator.java        детермінований генератор телеметрії 25 BESS з аномаліями
  BessProducer.java         producer: registry | dataset | live | bench-load
  CassandraSinkApp.java     Kafka → Cassandra (read_committed, manual commit, ідемпотентні upsert'и)
  CassandraStore.java       prepared statements, запис і читання Cassandra
  ApiServer.java            HTTP API для оператора мережі + dashboard
  SemanticsBench.java       consume-transform-produce у режимах at-most-once / at-least-once / exactly-once
  LatencyProbe.java         end-to-end latency для read_committed споживача
  Verifier.java             перевірки: stream (дублі/втрати), bench, replay, summary
  model/*.java              Reading, Device, Telemetry, AnnotatedReading, BessEvent, FrAgg, HealthState, DeviceState
app/src/main/resources/dashboard.html   dashboard (vanilla JS + SVG)
cql/bess_stream.cql         keyspace і 4 таблиці з коментарями
lab.py                      оркестратор етапів (Python 3.9+, лише stdlib)
results/                    *.csv, REPORT_TABLES.md, raw/ (логи, вивід cqlsh, дампи API, топологія)
```

## Запуск

```bash
cd lab4
docker compose up -d --build     # перша збірка образу ~3–5 хв (Maven тягне залежності), старт Cassandra ~1–2 хв
python3 lab.py all               # setup crash semantics perf demo replay report, ~40 хв
# або по етапах:
python3 lab.py setup             # топіки, схема Cassandra, довідник пристроїв (обов'язково першим)
python3 lab.py crash | semantics | perf | demo | replay | report
# УВАГА: replay читає стан, залишений demo. crash/semantics/perf очищають конвеєр,
# тому replay запускати одразу після demo (як у `all`): python3 lab.py demo replay
python3 lab.py live              # живий потік 25 msg/s на LIVE_SECONDS (900) — для скріншотів dashboard
open http://localhost:8080       # dashboard (перші хвилинні вікна — через ~70 с живого потоку)
docker compose down -v           # очищення
```

`PERF_SECONDS=12000 python3 lab.py perf` — коротший backlog (300 тис. записів) для швидкої перевірки;
`PERF_REPEATS=3` — більше повторів.

Вручну (для скріншотів):

```bash
docker logs bess4-streams | sed -n '/=== TOPOLOGY ===/,/=== END TOPOLOGY ===/p'
docker exec bess4-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list
docker exec bess4-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 \
  --topic bess-events --from-beginning --isolation-level read_committed --max-messages 10
docker exec bess4-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --list
docker exec -it bess4-cassandra cqlsh
  SELECT * FROM bess_stream.battery_health_state;
  SELECT * FROM bess_stream.freq_response_1m WHERE bess_id='BESS_013' AND day='2026-12-07' LIMIT 10;
  SELECT * FROM bess_stream.bess_events_by_type WHERE event_type='ANOMALY_DETECTED' AND day='2026-12-07' LIMIT 20;
curl 'http://localhost:8080/api/fleet?minutes=60'
curl 'http://localhost:8080/api/replay?bess_id=BESS_013&until=2026-12-07T10:15:00Z'
```

## Етапи lab.py і що вони вимірюють

Кожен етап починає з чистого конвеєра: зупиняє застосунки, перестворює топіки (і внутрішні топіки старих
`application.id`), робить TRUNCATE таблиць, бере новий `application.id` і нові consumer group. Тому будь-який
етап можна перезапускати окремо (крім `replay`, який читає дані `demo`).

| Етап | Що робить | Результат |
|---|---|---|
| `setup` | чекає healthy Kafka/Cassandra, створює топіки, застосовує CQL, пише довідник 25 BESS | `raw/topics_describe.txt`, `raw/describe_keyspace.cql` |
| `crash` | 3 прогони одного й того самого набору (20 хв часу подій, 30 000 записів, 500 msg/s): еталон EOS без збоїв; EOS з трьома `docker kill` (SIGKILL) Streams-додатку на 10/28/46 с і одним kill sink'а на 20 с; те саме з `at_least_once`. Verifier рахує очікувані вікна/виміри із симулятора, дублі та втрати в `bess-fr-1m`/`bess-events` (read_committed і read_uncommitted), розбіжності з еталоном, рядки й суми в Cassandra | `05_fault_tolerance.csv`, `05b_recovery.csv` (час до RUNNING), логи `raw/streams_*.log` |
| `semantics` | consume-transform-produce на «голих» клієнтах: at-most-once (коміт до обробки, acks=0), at-least-once (коміт після flush), exactly-once (транзакція на батч + `sendOffsetsToTransaction`). (1) 60 000 записів, 3 × `kill -9` → втрачені/дубльовані записи; (2) пропускна здатність на backlog 300 000 записів (2 повтори); (3) end-to-end latency при 25 msg/s (номінал варіанта) і 1000 msg/s | `06_semantics_crash.csv`, `07_semantics_throughput.csv`, `08_semantics_latency.csv` |
| `perf` | уся топологія Kafka Streams на backlog 600 000 записів: `at_least_once` (commit 30 с за замовчуванням і 100 мс) проти `exactly_once_v2` (100 мс за замовчуванням і 1000 мс); пропускна здатність, steady-state, час до коміту всього, commit latency | `09_streams_perf.csv` |
| `demo` | функціональний прогін EOS: 30 хв часу подій (45 000 записів) → Kafka → Cassandra; лічильники конвеєра, події за типами, KPI частотного регулювання по кожному BESS; зразки cqlsh, DLQ, подій, топологія | `01_pipeline.csv`, `02_events_by_type.csv`, `03_fr_by_device.csv`, `raw/cassandra_samples.txt`, `raw/topology.txt` |
| `replay` | replay журналу подій з Kafka і з Cassandra → порівняння з `battery_health_state`; узгодженість `responses` в агрегатах і `RESPONSE_EXECUTED` у журналі; стан BESS_013 на середину прогону; дампи HTTP API | `04_replay.csv`, `04b_replay_summary.csv`, `raw/api_*.json` |
| `live` | живий producer 25 msg/s (час подій = зараз) для dashboard | `raw/producer_live.log` |
| `report` | зводить усе в `results/REPORT_TABLES.md` (таблиці 1–9) | |

**Очікувані результати (гіпотези для перевірки, а не виміряні значення):**
`ref-eos` і `eos-kill` — 0 дублів, 0 втрат, 0 вікон, що відрізняються від еталону; частина записів видима лише
для `read_uncommitted` (скасовані транзакції). `alo-kill` — повторно видані фінальні вікна й події (усе, що
вийшло після останнього коміту, а за замовчуванням ALO комітить раз на 30 с). Крім того, store процесора
пише в changelog кожне оновлення одразу, тож після відновлення стан «випереджає» закомічений офсет:
частина подій при повторній обробці не виникає вдруге, а частина виникає — очікуються і дублі, і
розбіжності з еталоном (`events_missing/extra_vs_reference`). Проєкція SoH застосовує дублі подій двічі
(`SoH: застосовано подій` > унікальних подій). У Cassandra кількість рядків правильна, бо upsert, але значення
частини рядків хибні: ідемпотентний sink не рятує, якщо помилку вже зробив сам Streams-додаток.
У `semantics`: at-most-once — втрати без дублів, at-least-once — дублі без втрат, exactly-once — 0/0 для
read_committed. Ціна EOS: нижча пропускна здатність і latency на рівні commit interval.

## Ресурси (VM Docker на 8 ГБ)

| Контейнер | Heap / ліміт | Очікувано RSS |
|---|---|---|
| bess4-kafka | 1 ГБ / 1.5 ГБ | ~1.2 ГБ |
| bess4-cassandra | 1 ГБ / 2.5 ГБ | ~1.6–2 ГБ |
| bess4-streams | 384 МБ / 768 МБ (+ RocksDB off-heap) | ~0.5–0.6 ГБ |
| bess4-sink (+API) | 256 МБ / 512 МБ | ~0.3–0.4 ГБ |
| bess4-tools | 384 МБ / 768 МБ (лише під час команд) | ~0.1–0.5 ГБ |
| **Разом** | | **~4–5 ГБ** |

Диск: < 1 ГБ (найбільший — backlog етапу `perf`, ~200 МБ, перестворюється на кожен прогін).
Кластер ЛР3 перед запуском треба зупинити (`docker compose down` у `lab3/`): разом вони в 8 ГБ не вмістяться.

## Як підключити кластер Cassandra з ЛР3 замість одного вузла

1. Підняти кластер ЛР3 (`cd ../lab3 && docker compose up -d`), у `cql/bess_stream.cql` змінити реплікацію на
   `{'class': 'NetworkTopologyStrategy', 'dc1': 3}` і застосувати схему на `cass1`
   (`docker exec -i cass1 cqlsh < cql/bess_stream.cql`).
2. Додати `docker-compose.override.yml` у `lab4/`:
   ```yaml
   services:
     sink:   {environment: {CASSANDRA_CONTACT_POINTS: "cass1:9042,cass2:9042,cass3:9042"}, networks: [default, lab3], depends_on: !reset {}}
     tools:  {environment: {CASSANDRA_CONTACT_POINTS: "cass1:9042,cass2:9042,cass3:9042"}, networks: [default, lab3]}
   networks:
     lab3: {external: true, name: bess-cassandra-opt_default}
   ```
3. Запускати без локального вузла: `docker compose up -d --build kafka streams sink tools`.
   У `lab.py` змінити `CASS = "cass1"` (для `cqlsh`/TRUNCATE). DC у ЛР3 теж `dc1`, тож драйвер не змінюється;
   консистентність `LOCAL_QUORUM` при RF=3 означає 2 з 3 реплік.

## Чек-лист: вимога методички → де виконано

| Вимога | Де |
|---|---|
| Завд. 1: Kafka Streams-додаток | `StreamsApp.java`, контейнер `bess4-streams` |
| Завд. 2: агрегації, windowing | `TimeWindows.ofSizeAndGrace(1 хв, 5 с)` + `aggregate` + `suppress` (`StreamsApp`); `aggregate` проєкції SoH |
| Завд. 2: join | `leftJoin` KStream–GlobalKTable `bess-registry` (номінальна потужність/напруга для droop і правил) |
| Завд. 2: stateless-операції (теорія 2.3) | `mapValues` (parse), `filter` (валідація/DLQ), `flatMapValues` (події) |
| Завд. 3: exactly-once | `processing.guarantee=exactly_once_v2` (`StreamsApp.config`), брокер з `transaction.state.log.*` = 1 (`docker-compose.yml`) |
| Завд. 4: аномалії в реальному часі | `FrequencyResponseProcessor`: правила (49.8/50.2 Гц, стрибки > 50 %, температура, SoC, напруга, timeout) + Z-score (Велфорд) |
| Завд. 5: Cassandra (агрегати й аномалії) | `CassandraSinkApp` → `freq_response_1m`, `bess_event_log`, `bess_events_by_type`, `battery_health_state` |
| Завд. 6: відмовостійкість | `lab.py crash` → `05_fault_tolerance.csv`, `05b_recovery.csv`; лог відновлення зі changelog (`"event":"restore"`) |
| Завд. 7: порівняння з at-least-once і at-most-once | `lab.py semantics` (усі три семантики, `06`–`08`), `lab.py perf` (Streams ALO vs EOS, `09`) |
| Завд. 8: dashboard | `http://localhost:8080` (`dashboard.html` + `ApiServer`), дані — `lab.py live` або `demo` |
| A.1: вікна 1 хв для frequency response | tumbling 1 хв, `bess-fr-1m`, `freq_response_1m` |
| A.2: response_time, regulation_accuracy, throughput | `FrAgg`: `avg/max_response_ms`, `regulation_accuracy_pct`, `samples` + `energy_throughput_kwh` |
| A.3: Event Store для settlement | топік `bess-events` (retention ∞) + `bess_event_log` |
| A.4: replay для performance verification | `Verifier replay` (`lab.py replay` → `04_*.csv`), `/api/replay` |
| A.5: події FREQUENCY_EVENT, RESPONSE_EXECUTED, CYCLE_COMPLETED | `FrequencyResponseProcessor` (+ `ANOMALY_DETECTED`) → `02_events_by_type.csv` |
| A.6: state для SoH | KTable `battery-health-store` (fold подій) → `battery_health_state` |
| A.7: API для оператора мережі | `ApiServer`: `/api/health`, `/api/fleet`, `/api/fr`, `/api/events`, `/api/replay` |
| A: таблиці `bess_event_log`, `battery_health_state` | `cql/bess_stream.cql` (+ `freq_response_1m`, `bess_events_by_type`) |
| Заг. 1: producer з реалістичними даними | `BessSimulator` + `BessProducer` (25 BESS × 1 Гц, фізика SoC/температури/напруги, несправності) |
| Заг. 2: consumer з manual commit і read_committed | `CassandraSinkApp` (`enable.auto.commit=false`, `commitSync` після запису, `read_committed`) |
| Заг. 3: windowing згідно з підваріантом | Tumbling 1 хв |
| Заг. 4: state store між вікнами («Faust Table») | `fr-device-state` (Welford, епізоди, лічильник циклів) і `battery-health-store`, RocksDB + changelog |
| Заг. 5: транзакції (Event Sourcing) | append-only журнал + проєкція + replay; EOS-транзакції Kafka |
| Заг. 6: 2–3 таблиці Cassandra | 4 таблиці |
| Теорія 5.1: TTL за типами даних | агрегати 30 днів, аномалії 90 днів, журнал — без TTL |

## Що змінити для підваріантів Б/В

Б (Hopping 15 хв / 5 хв + Saga): `TimeWindows.ofSizeAndGrace(15 хв, …).advanceBy(5 хв)`, процесор історії цін
і 2-крокова сага (charge → discharge, компенсації) з таблицями `arbitrage_aggregates`, `trading_positions`,
`saga_log`. В (Session gap 30 с + 2PC): `SessionWindows.ofInactivityGapWithNoGrace(30 с)` для циклів
заряд/розряд і координатор 2PC для `cycle_sessions` + `market_settlement` + `transaction_log`.
Producer, sink, експерименти з відмовами й семантиками лишаються тими самими.
