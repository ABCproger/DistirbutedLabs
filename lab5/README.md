# ЛР 5 — Моніторинг та алертинг енергетичних систем (Prometheus + Grafana)
## Варіант 10 «Системи накопичення енергії (BESS)», підваріант А «Frequency regulation»

Prometheus збирає метрики з трьох джерел: Python-експортера флоту з 20 BESS-станцій (симуляція з тактом 1 с),
брокера Kafka і вузла Cassandra зі стеку ЛР4 (через JMX exporter javaagent) та kafka-exporter (consumer lag).
Grafana показує два дашборди (регулювання частоти та інфраструктура Kafka/Cassandra) і має власні
алерти. Усе — конфігурація як код: дашборди, джерело даних, правила алертів Prometheus і Grafana, точка
контакту. Оркестратор `lab.py` піднімає стек, перевіряє цілі, примусово викликає кожен алерт і вимірює
переходи inactive → pending → firing, виконує аналіз даних (завдання 7) і збирає таблиці для звіту.

> **Припущення.** У ЛР 1–4 виконувався підваріант А, тому й тут обрано підваріант А «Frequency regulation».

---

## 1. Що вимагає методичка

**Мета:** побудувати базову систему моніторингу для енергетичних баз даних з Prometheus і Grafana, налаштувати
збір метрик від Apache Kafka та Cassandra, створити дашборд і алерти для критичних ситуацій.

**Завдання (загальні):** встановити й налаштувати Prometheus; встановити Grafana; створити дашборд для
моніторингу Kafka та Cassandra; налаштувати базові алерти; виконати аналіз метрик і створити звіт.

**Хід роботи:**
1. Встановлення Prometheus (`prometheus.yml`, scrape-цілі).
2. Python-програма з метриками (`prometheus_client`, Counter/Gauge, порт 8000, `/metrics`).
3. Встановлення Grafana, додавання Prometheus як джерела даних.
4. Dashboard (time series, gauge з порогами, stat, legend `{{station}}`, одиниці виміру).
5. Alerting rules у `alerts.yml` (`for:`, `labels`, `annotations`), перевірка `promtool`, стани Inactive/Pending/Firing, тест алертів.
6. Алерти в Grafana (правило з панелі, умова, Evaluate every, For; опційно — точка контакту).
7. Простий аналіз даних PromQL-запитами (зі скріншотами).

**Варіант 10 (BESS):** 20 станцій (10–50 МВт, 20–100 МВт·год), призначення — frequency regulation, peak shaving,
arbitrage; дані кожну секунду. Базові метрики: потужність, МВт (**+charge / −discharge**), SOC, %, SOH, %,
частота мережі, Гц, режим роботи (frequency_regulation / peak_shaving / arbitrage / standby), температура, °C,
кількість циклів.

**Підваріант А «Frequency regulation»:**
1. Код: частота мережі з відхиленнями; response time BESS; regulation accuracy.
2. Дашборд: grid frequency (real-time); BESS response (time series charge/discharge); response time (мс); performance score.
3. Алерти: відхилення частоти > ±0,1 Гц протягом 10 с; повільний response > 100 мс; SOC не оптимальний < 40 % або > 85 %; регулювання неефективне.
4. Аналіз: regulation performance; revenue from regulation; response time statistics; optimal SOC range.

**Контрольні питання** — підказки до відповідей у розділі 12.

---

## 2. Архітектура

```
                 Docker-мережа bess-lab4_default (зовнішня для lab5)
 ┌──────────────────────────── ЛР4 (bess-lab4) ─────────────────────────────┐
 │ bess4-kafka  ── javaagent :7071/metrics ─┐    bess4-streams, bess4-sink,  │
 │ bess4-cassandra ─ javaagent :7070/metrics ┤    bess4-tools (без змін)     │
 └───────────────────────────────────────────┼───────────────────────────────┘
 ┌──────────────────────────── ЛР5 (bess-lab5) ┼──────────────────────────────┐
 │ bess5-kafka-exporter :9308 ── kafka_consumergroup_lag                       │
 │ bess5-exporter :8000 ── 20 BESS, 1 такт/с, /metrics + /scenario/* + webhook │
 │        └─ Kafka producer ──► bess4-kafka, топік bess5-telemetry (20 msg/с)   │
 │ bess5-prometheus :9090 ── scrape 1 с (BESS) / 5–10 с (JMX), alerts.yml      │
 │ bess5-grafana :3000 ── datasource, 2 дашборди, 5 Grafana-алертів, webhook ──┼─► bess5-exporter
 └─────────────────────────────────────────────────────────────────────────────┘
        ▲ lab.py (хост): Prometheus/Grafana HTTP API, docker, docker compose
```

- `lab4/docker-compose.yml` **не змінюється**. JMX-агент додається файлом-перекриттям
  `docker-compose.lab4-jmx.yml`, який передається другим `-f`.
- Агент підключається не через `environment:`, а в обгортці команди запуску сервера: інакше `KAFKA_OPTS` /
  `JVM_EXTRA_OPTS` успадкували б усі `docker exec`-утиліти (`kafka-topics.sh`, healthcheck
  `kafka-broker-api-versions.sh`, `nodetool`), кожна з них запускала б другий агент на тому ж порту й падала б з
  «Address already in use».

### Файли

| Файл | Призначення |
|---|---|
| `docker-compose.yml` | Prometheus 3.5.0, Grafana 12.1.1 (OSS), BESS-експортер, kafka-exporter 1.8.0; мережа ЛР4 як зовнішня |
| `docker-compose.lab4-jmx.yml` | перекриття для ЛР4: javaagent у Kafka (:7071) і Cassandra (:7070) |
| `scripts/fetch_jmx_agent.sh` | завантаження `jmx_prometheus_javaagent-1.0.1.jar` з Maven Central + перевірка SHA-1 |
| `jmx/kafka.yml`, `jmx/cassandra.yml` | правила JMX exporter (назви метрик — як у методичці) |
| `exporter/bess_exporter.py` | симулятор флоту + експортер (`prometheus_client`), HTTP-керування сценаріями |
| `prometheus/prometheus.yml` | scrape-цілі та інтервали |
| `prometheus/alerts.yml` | 4 алерти підваріанта А + 8 інфраструктурних |
| `grafana/provisioning/datasources/prometheus.yml` | джерело даних Prometheus (uid `prometheus`) |
| `grafana/provisioning/dashboards/provider.yml` | завантаження дашбордів із `grafana/dashboards/` |
| `grafana/dashboards/bess-frequency-regulation.json` | дашборд підваріанта А (uid `bess-fr`) |
| `grafana/dashboards/infrastructure.json` | дашборд Kafka + Cassandra (uid `bess-infra`) |
| `grafana/provisioning/alerting/bess-rules.yaml` | Grafana-managed алерти (завдання 6), згенеровано |
| `grafana/provisioning/alerting/notifications.yaml` | точка контакту webhook + політика сповіщень (завдання 6.3) |
| `scripts/gen_grafana.py` | генератор дашбордів і Grafana-алертів (одне джерело ідентифікаторів панелей) |
| `lab.py` | оркестратор: `jmx up check load scenarios infra soak analysis report` |
| `results/` | CSV, `REPORT_TABLES.md`, сирі відповіді API (`raw/`) |

---

## 3. Відступи від методички та припущення

| Методичка | Тут | Чому |
|---|---|---|
| Prometheus 2.45 з tar-архіву, Grafana 10.2 з apt | Docker-образи `prom/prometheus:v3.5.0`, `grafana/grafana:12.1.1` | стек ЛР4 уже в Docker; актуальні версії; конфігурація та сама |
| `scrape_interval: 15s`, `evaluation_interval: 15s` | BESS: scrape 1 с, група правил — 2 с; інше — 5 с (Cassandra JMX — 10 с) | варіант: «дані кожну секунду»; алерт «10 с» неможливо помітити при оцінці раз на 15 с |
| Назви алертів кирилицею (`АномальнаНапруга`) | `BessFrequencyDeviation` тощо, тексти українською | Prometheus < 3.0 відхиляє не-ASCII назви алертів; назва — ідентифікатор |
| Grafana-алерт створюється в UI | provisioning-файл, правило прив'язане до панелі (`__dashboardUid__`, `__panelId__`) | відтворюваність; у UI видно як звичайне правило з панеллю |
| Метрика, панель і алерт напруги (`energy_voltage_kv`) | немає; натомість частота, SOC, час відгуку, score | у варіанті 10 напруги серед базових метрик немає; панелі й алерти — за підваріантом А |
| Топік `energy.telemetry`, `energy_messages_sent_total` | топік `bess5-telemetry`, `bess_messages_sent_total{station,status}` | назви за варіантом; логіка та сама: producer + лічильник success/error |
| Email-сповіщення | webhook на експортер (`/grafana-webhook`) | не потрібен SMTP; доставку видно в `lab.py` і метриці |
| `kafka_consumergroup_lag` | з окремого kafka-exporter | lag — не JMX-метрика брокера |
| Лічильники без суфікса | `..._total` (`kafka_server_brokertopicmetrics_messagesinpersec_total`, `bess_cycles_total`) | Counter у Prometheus-клієнтах (JMX exporter 1.x, `prometheus_client`) завжди має `_total` |
| Час відгуку «(ms)» | гістограма `bess_response_time_ms` у мілісекундах | одиниця завдання; конвенція Prometheus радить секунди — свідомий вибір для відповідності порогу «100 мс» |

**Модель симуляції (припущення, задокументовані в коді):**

- **Частота:** процес Орнштейна–Уленбека навколо 50 Гц (σ ≈ 20–27 мГц) + випадкові «аварійні» події
  (у середньому 4 на годину; амплітуда 0,08–0,22 Гц, 70 % — провали; надир за ~4 с, відновлення τ = 20–60 с).
  Короткі події дають pending без firing, довгі — firing. Кожна станція вимірює частоту з шумом ±1,5 мГц.
- **Режими:** BESS_001–012 — frequency_regulation, 013–015 — peak_shaving, 016–018 — arbitrage, 019–020 — standby.
  Режим змінюється через `/mode`.
- **Регулювання (FCR-подібне):** уставка = P_рег · Δf / 0,2 Гц (повна активація при ±200 мГц), зона нечутливості
  ±10 мГц, P_рег = 80 % номінальної потужності. Знак: f > 50 Гц → заряд (+), f < 50 Гц → розряд (−). У спокійні
  періоди (|Δf| < 50 мГц) — відновлення SOC до 60 % потужністю до 10 % номіналу.
- **Час відгуку** — від отримання нової уставки до досягнення 90 % потрібної зміни потужності; моделюється з
  роздільністю до частки мілісекунди: медіана станції 22–55 мс (BESS_009 — 78 мс, «старий інвертор», його p95
  ≈ 130–145 мс, тож алерт «повільний відгук» спрацьовує й без сценаріїв), логнормальний розкид (σ = 0,25) +
  мережевий джитер (у середньому 4 мс); епізоди деградації ×2,2–3 тривалістю 60–180 с (~1 раз на 4 год на станцію).
  Фактична потужність = мертвий час (час відгуку) + рампа 150 мс, плюс шум 1,2 % номіналу.
- **Обмеження BMS:** повна потужність розряду лише при SOC ≥ 40 %, заряду — лише при SOC ≤ 85 % (лінійне
  зниження до 0 при 10 % / 95 %). Звідси діапазон 40–85 % для симетричного резерву.
- **Точність** = 1 − |P_факт − P_уставка| / max(|P_уставка|, 0,2·P_рег).
- **Performance score** = 0,5·точність + 0,3·затримка + 0,2·готовність за SOC, ковзне середнє 60 с.
  Затримка = 1 при ≤ 100 мс, лінійно до 0 при 500 мс; готовність = 1 при SOC 40–85 %. Пороги: 0,75 —
  неефективне регулювання, 0,4 — дискваліфікація (за аналогією з PJM Performance Score).
- **Дохід:** P_рег × 15 EUR/МВт/год × score (0 при score < 0,4). 15 EUR/МВт/год — середина діапазону
  європейських аукціонів FCR 2023–2025 (змінна `FCR_PRICE_EUR_PER_MW_H`).
- **Цикли:** розряджена енергія / ємність (еквівалентні повні цикли) + «історичний» пробіг 150–2200 циклів на
  старті; SOH зменшується на 0,004 % за цикл (×2 при T > 35 °C). Температура: навколишнє середовище (добова
  хвиля 12–24 °C) + 14 °C · |P|/P_ном, τ = 5 хв.
- Детермінованість: `SEED=42` (параметри станцій і перебіг симуляції за однакових сценаріїв).

---

## 4. Вимоги та пам'ять

- Запущений стек ЛР4 (`cd ../lab4 && docker compose up -d --build`, далі `python3 lab.py setup`).
- Docker Desktop (VM ≈ 8 ГБ): ЛР4 займає 4–5 ГБ. Ліміти ЛР5: Prometheus 512 МБ, Grafana 384 МБ, експортер 192 МБ,
  kafka-exporter 96 МБ (разом ≈ 1,1 ГБ, фактично ≈ 0,4–0,6 ГБ). JMX-агенти додають ~30–60 МБ до кожної JVM
  (в межах наявних `mem_limit` ЛР4).
- Python 3.9+ на хості (лише стандартна бібліотека), `curl` для завантаження агента.

---

## 5. Порядок запуску

```bash
cd lab5

# 0) ЛР4 має працювати
docker ps --format '{{.Names}}' | grep bess4-

# 1) JMX exporter: завантажити агент і перестворити Kafka + Cassandra ЛР4 з ним (дані в томах зберігаються)
sh scripts/fetch_jmx_agent.sh
docker compose -f ../lab4/docker-compose.yml -f docker-compose.lab4-jmx.yml up -d kafka cassandra
docker restart bess4-sink bess4-streams          # застосунки ЛР4 перепідключаються до нового брокера
#    (або все це однією командою: python3 lab.py jmx)

# 2) моніторинг
docker compose up -d --build                     # або: python3 lab.py up
python3 lab.py check                             # усі цілі UP, правила, метрики, Grafana

# 3) навантаження на Kafka/Cassandra (live-продюсер ЛР4, 25 msg/s, 110 хв)
python3 lab.py load

# 4) алерти підваріанта А і інфраструктурні (≈ 15 хв)
python3 lab.py scenarios
python3 lab.py infra                             # INFRA_PAUSE_CASSANDRA=1 — ще й «вузол Cassandra недоступний»

# 5) аналіз (завдання 7) і таблиці звіту — після ≥ 20–30 хв роботи експортера
python3 lab.py analysis                          # ANALYSIS_MINUTES=60 за замовчуванням
python3 lab.py report                            # results/REPORT_TABLES.md

# або все підряд (≈ 65 хв, бо `soak` чекає на повне вікно аналізу): python3 lab.py all
```

Інтерфейси: Grafana http://localhost:3000 (admin / admin), Prometheus http://localhost:9090 (Alerts, Graph,
Status → Targets), експортер http://localhost:8000/metrics, http://localhost:8000/scenarios.

Перевірка конфігурації (Корисні команди методички, в контейнері):

```bash
docker exec bess5-prometheus promtool check config /etc/prometheus/prometheus.yml
docker exec bess5-prometheus promtool check rules /etc/prometheus/alerts.yml
curl -s localhost:9090/api/v1/targets | python3 -m json.tool | grep -E '"(job|health)"'
curl -s -X POST localhost:9090/-/reload          # після редагування prometheus.yml / alerts.yml
```

Повернути ЛР4 без агента: `docker compose -f ../lab4/docker-compose.yml up -d kafka cassandra`.
Увага: звичайний `docker compose up -d` у каталозі `lab4` теж перестворить Kafka/Cassandra без агента.
Зупинити ЛР5: `docker compose down` (дані Prometheus/Grafana у томах; `down -v` — видалити й їх).

---

## 6. Етапи `lab.py`

| Етап | Що робить | Результат |
|---|---|---|
| `jmx` | завантажує агент (якщо нема), перестворює `kafka`, `cassandra` ЛР4 з перекриттям, чекає healthy, перезапускає `bess4-sink`, `bess4-streams` | лог |
| `up` | `docker compose up -d --build`, чекає готовності Prometheus / Grafana / експортера, `POST /-/reload` | лог |
| `check` | `/api/v1/targets`, `/api/v1/rules`, наявність ключових метрик, здоров'я джерела даних Grafana, дашборди, Grafana-алерти, точки контакту | `00_targets.csv`, `00_rules.csv`, `00_metrics.csv`, `00_stations.csv` |
| `load` | `python3 ../lab4/lab.py live` (25 msg/s, `LIVE_SECONDS`=6600) | трафік у Kafka/Cassandra |
| `scenarios` | вимикає випадкові події, по черзі запускає 4 сценарії, щосекунди опитує `/api/v1/alerts` (Prometheus) і `/api/prometheus/grafana/api/v1/alerts` (Grafana), фіксує pending / firing / доставку webhook, скасовує сценарій і чекає resolved | `01_alert_scenarios.csv`, `raw/alerts_*.json` |
| `infra` | зупиняє експортер (BessExporterDown); створює групу `bess5-lag-probe`, яка один раз комітить офсети `bess-telemetry` і більше не читає — lag росте на 25/с (KafkaConsumerLagHigh), потім групу видаляє; опційно `docker pause` Cassandra | `02_infra_alerts.csv` |
| `soak` | чекає, доки від початку прогону (`up`) мине `ANALYSIS_MINUTES` | лог |
| `analysis` | PromQL-аналіз за останні `ANALYSIS_MINUTES` (завдання 7) | `03_…09_*.csv`, `analysis_meta.json` |
| `report` | таблиці для звіту | `REPORT_TABLES.md` |

Сценарії експортера (можна запускати й вручну):

```bash
curl 'localhost:8000/scenario/freq_dip?seconds=60&offset=-0.15'           # частота 49,85 Гц
curl 'localhost:8000/scenario/slow_response?station=BESS_003&factor=4&seconds=180'
curl 'localhost:8000/scenario/soc_low?station=BESS_005&soc=30&seconds=180' # також soc_high (90 %)
curl 'localhost:8000/scenario/regulation_fail?station=BESS_007&seconds=240'
curl 'localhost:8000/scenario/clear'                                       # скасувати всі
curl 'localhost:8000/control?auto_events=0'                                # вимкнути випадкові події
curl 'localhost:8000/mode?station=BESS_019&mode=frequency_regulation'      # змінити режим (мітка mode)
curl 'localhost:8000/grafana-webhook'                                      # отримані сповіщення Grafana
```

Активний сценарій видно як метрику `bess_scenario_active` і як помаранчеву анотацію на дашборді.

---

## 7. Метрики експортера

| Метрика | Тип | Мітки | Зміст |
|---|---|---|---|
| `bess_power_mw` | Gauge | station | потужність, МВт (+ заряд / − розряд) |
| `bess_power_setpoint_mw` | Gauge | station | уставка регулятора/графіка, МВт |
| `bess_soc_percent`, `bess_soh_percent` | Gauge | station | SOC, SOH, % |
| `bess_grid_frequency_hz` | Gauge | station | частота мережі в точці підключення |
| `bess_mode` | Gauge (0/1) | station, mode | режим роботи (state set) |
| `bess_temperature_celsius` | Gauge | station | температура, °C |
| `bess_cycles_total` | Counter | station | еквівалентні повні цикли |
| `bess_energy_mwh_total` | Counter | station, direction | енергія заряду / розряду |
| `bess_response_time_ms` | Histogram | station | час відгуку, мс (бакети 10…1000) |
| `bess_response_time_last_ms` | Gauge | station | останній виміряний час відгуку |
| `bess_regulation_accuracy_ratio` | Gauge | station | точність регулювання (0..1), лише FR |
| `bess_performance_score` | Gauge | station | performance score, ковзне 60 с, лише FR |
| `bess_regulation_revenue_eur_total` | Counter | station | дохід від регулювання, EUR |
| `bess_frequency_excursions_total` | Counter | direction | виходи частоти за ±0,1 Гц |
| `bess_rated_power_mw`, `bess_capacity_mwh`, `bess_regulation_capacity_mw` | Gauge | station | паспорт і заявлена регулювальна потужність |
| `bess_station_info` | Gauge (=1) | station, location | довідка |
| `bess_messages_sent_total` | Counter | station, status | повідомлення телеметрії, відправлені в Kafka (`success` — підтверджено брокером, `error`) |
| `bess_scenario_active` | Gauge | scenario, station | примусовий сценарій |

Чому Counter, а не Gauge: дохід, цикли, енергія, кількість відгуків лише зростають; швидкість рахується
`rate()/increase()` і переживає перезапуск експортера (скидання лічильника). Чому Histogram: потрібні p50/p95/p99
часу відгуку по станціях і по флоту — `histogram_quantile` агрегує бакети з будь-якої кількості станцій
(середнє з процентилів так не порахувати).

JMX-метрики (назви з методички): `kafka_server_brokertopicmetrics_messagesinpersec_total{topic}`,
`kafka_server_replicamanager_underreplicatedpartitions`, `kafka_controller_kafkacontroller_activecontrollercount`,
`kafka_network_requestmetrics_totaltimems{request,percentile}` (зокрема транзакційні `InitProducerId`,
`AddPartitionsToTxn`, `EndTxn`, `WriteTxnMarkers` — ЛР4 працює з exactly_once_v2),
`kafka_consumergroup_lag{consumergroup,topic,partition}` (kafka-exporter),
`cassandra_table_readlatency` / `cassandra_table_writelatency{keyspace,table,percentile}` (мс),
`cassandra_clientrequest_latency_ms{operation,percentile}`, `cassandra_clientrequest_requests_total`,
`cassandra_storage_load` (байти), `cassandra_compaction_pendingtasks`, `cassandra_table_livesstablecount`,
`cassandra_droppedmessage_dropped_total`, `cassandra_threadpools_pendingtasks`, JVM: `jvm_memory_used_bytes`,
`jvm_gc_collection_seconds`.

---

## 8. Алерти

### Prometheus (`prometheus/alerts.yml`, завдання 5)

| Алерт | Умова (PromQL) | for | Група / інтервал |
|---|---|---|---|
| `BessFrequencyDeviation` | `avg(bess_grid_frequency_hz) > 50.1 or < 49.9` | 10s | bess, 2 с |
| `BessSlowResponse` | `histogram_quantile(0.95, sum by (station, le)(rate(bess_response_time_ms_bucket[30s]))) > 100` | 30s | bess, 2 с |
| `BessSocNotOptimal` | `(SOC < 40 or SOC > 85) and` станція в режимі FR | 1m | bess, 2 с |
| `BessRegulationIneffective` | `bess_performance_score < 0.75 and` станція в режимі FR | 1m | bess, 2 с |
| `BessExporterDown` | `up{job="bess-exporter"} == 0` | 30s | bess, 2 с |
| `KafkaBrokerDown`, `CassandraNodeDown` | `up{job=...} == 0` | 30s | infra, 5 с |
| `KafkaUnderReplicatedPartitions` | `> 0` | 1m | infra |
| `KafkaNoActiveController` | `sum(activecontrollercount) != 1` | 30s | infra |
| `KafkaConsumerLagHigh` | `sum by (consumergroup)(kafka_consumergroup_lag) > 1000` | 1m | infra |
| `CassandraHighReadLatency` | p99 читання > 50 мс | 2m | infra |
| `CassandraPendingCompactions` | > 20 | 5m | infra |

Тривалості `for` для «SOC не оптимальний» (1 хв), «регулювання неефективне» (1 хв) і «повільний відгук» (30 с) у
методичці не задано — обрано так, щоб відсіяти поодинокі сплески. «Повільний відгук» оцінюється за p95 у вікні
30 с, а не за кожним окремим відгуком: одиночні викиди > 100 мс трапляються й у справної станції.

**Чому 10 с потребують короткого інтервалу.** Pending виникає на першій оцінці, коли умова істинна; firing — на
першій оцінці, коли умова тримається вже ≥ `for`. Із групою, що оцінюється кожні 2 с, і scrape 1 с алерт
частоти переходить у firing через 10–12 с після того, як частота вийшла за межі (плюс ≤ 1 с затримки scrape).
При `evaluation_interval: 15s` перша й друга оцінки розділені 15 с — `for: 10s` фактично означав би 15–30 с.

### Grafana (`grafana/provisioning/alerting/bess-rules.yaml`, завдання 6)

Папка «BESS Lab5 Alerts», групи оцінюються кожні 10 с (мінімум Grafana за замовчуванням). Кожне правило:
A — PromQL (instant), B — Reduce (last), C — Threshold; прив'язане до панелі дашборду.

| Правило | Запит A | Умова C | For | Панель |
|---|---|---|---|---|
| Відхилення частоти > ±0,1 Гц (10 с) | `abs(avg(bess_grid_frequency_hz) - 50)` | > 0,1 | 10s | «Частота мережі (реальний час)» |
| Повільний відгук > 100 мс | p95 за 1 хв по станціях | > 100 | 30s | «Час відгуку BESS» |
| SOC не оптимальний | SOC станцій у режимі FR | outside_range 40…85 | 1m | «SOC по станціях» |
| Регулювання неефективне | score станцій у режимі FR | < 0,75 | 1m | «Performance score по станціях» |
| Kafka: consumer lag > 1000 | `sum by (consumergroup)(kafka_consumergroup_lag)` | > 1000 | 1m | «Consumer lag по групах» |

Сповіщення: точка контакту `lab5-webhook` (POST на `http://bess-exporter:8000/grafana-webhook`), політика
групує за `alertname`, `group_wait` 5 с.

---

## 9. Дашборди (завдання 4)

**«BESS — регулювання частоти (ЛР5, варіант 10, підваріант А)»** (`bess-fr`, домашній дашборд; змінна «Станція»,
оновлення 5 с, останні 15 хв):
- Частота мережі: Stat (пороги 49,8 / 49,9 / 50,1 / 50,2 Гц), Gauge відхилення в мГц, Time series у реальному
  часі (крок 1 с, червоні зони поза ±0,1 Гц).
- Відгук BESS: потужність станцій FR (+ заряд / − розряд); уставка флоту vs фактична потужність разом із Δf
  (права вісь); час відгуку p50/p95/p99 з лінією 100 мс; Bar gauge p95 по станціях; Heatmap бакетів гістограми.
- Якість і дохід: Gauge performance score флоту, Bar gauge score по станціях (пороги 0,4 / 0,75), точність
  регулювання, дохід за обраний період (EUR), швидкість доходу €/год, дохід по станціях.
- Стан батарей: SOC по станціях (червоний поза 40–85 %), SOC у часі, таблиця (режим, SOC, SOH, температура,
  цикли, P ном., ємність), температура, потужність усіх режимів.
- Телеметрія в Kafka: повідомлень за секунду (експортер і брокер), відправлено й помилок за період.
- Алерти: список Grafana-алертів (pending/firing), кількість станцій за режимами.

**«Інфраструктура — Kafka та Cassandra (ЛР5)»** (`bess-infra`): стан усіх цілей (`up`); Kafka — повідомлень/с
по топіках (`rate(...messagesinpersec_total[1m])`), трафік, under-replicated, активний контролер, offline-партиції,
кількість партицій і груп, завантаженість обробників, p99 TotalTimeMs (зокрема транзакційні запити), consumer lag
по групах і по партиціях, запитів/с; Cassandra — запитів/с, затримки p50/p99, `cassandra_table_readlatency`
/ `writelatency` по таблицях, `cassandra_storage_load`, компакції, dropped messages, Live SSTables, черги пулів;
JVM — heap і частка часу GC для обох JVM.

Дашборди редагуються в `scripts/gen_grafana.py` (`python3 scripts/gen_grafana.py` перегенеровує JSON і YAML);
зміни в UI дозволені, але після перезапуску Grafana повертається версія з файлу.

---

## 10. Аналіз даних (завдання 7) — `python3 lab.py analysis`

| Файл | Зміст |
|---|---|
| `03_frequency.csv`, `03b_frequency_hist.csv` | середнє, σ, мін/макс, P1/P99, частки часу в ±10/50 мГц і поза ±0,1/0,2 Гц, кількість і тривалість виходів, гістограма по 10 мГц; кореляція Δf і потужності FR-флоту (`analysis_meta.json`) |
| `04_response_time.csv`, `04b_response_buckets.csv` | response time statistics: кількість, середнє, p50/p90/p95/p99, мін/макс, частка > 100 мс — по станціях і флоту; розподіл по бакетах |
| `05_regulation.csv` | regulation performance: середній/мінімальний score, частка часу score < 0,75, точність (середня і P5), енергія заряду/розряду |
| `06_revenue.csv` | revenue from regulation: дохід за вікно, максимум при score = 1, реалізована частка, EUR/добу, EUR/рік, EUR/МВт/добу |
| `07_soc_bins.csv`, `07b_soc_time_in_range.csv` | optimal SOC range: точність і score по 10-відсоткових інтервалах SOC (парні вибірки), висновок про діапазон; час у 40–85 % по станціях |
| `08_promql_examples.csv` | PromQL-запити в стилі методички (середня потужність, максимум за годину, increase, topk, перевірка відхилення) з результатами |
| `09_infra.csv` | Kafka/Cassandra/JVM за вікно (середнє/максимум) |

Вікно аналізу охоплює й періоди примусових сценаріїв (вони видні в таблицях як погіршення окремих станцій);
щоб отримати «чисту» картину, запустіть `analysis` з `ANALYSIS_MINUTES`, меншим за час після сценаріїв.

---

## 11. Скріншоти для звіту

1. `docker ps` (контейнери bess4-* і bess5-*), `http://localhost:8000/metrics` (фрагмент із `# HELP/# TYPE`
   для Counter, Gauge, Histogram).
2. Prometheus → Status → Targets: усі 6 цілей UP (bess-exporter, kafka-jmx, cassandra-jmx, kafka-exporter,
   prometheus, grafana).
3. Prometheus → Status → Rules (або Alerts): дві групи, інтервали 2 с і 5 с; вивід `promtool check rules`.
4. Prometheus → Alerts під час `lab.py scenarios`: `BessFrequencyDeviation` у **Pending** і потім у **Firing**;
   `BessSlowResponse{station="BESS_003"}` (і постійно повільна BESS_009), `BessSocNotOptimal{station="BESS_005"}`,
   `BessRegulationIneffective{station="BESS_007"}`, `KafkaConsumerLagHigh{consumergroup="bess5-lag-probe"}`.
5. Grafana → Connections → Data sources → Prometheus → «Save & test» (успішно).
6. Дашборд `bess-fr` повністю (2–3 скріншоти): частота з провалом (сценарій `freq_dip` з анотацією), відповідь
   флоту (уставка vs факт + Δf), час відгуку з перевищенням 100 мс, heatmap, performance score з падінням BESS_007,
   SOC з BESS_005 у червоній зоні, дохід.
7. Дашборд `bess-infra`: повідомлень/с по топіках під навантаженням `load`, consumer lag, p99 запитів, затримки
   Cassandra, heap JVM.
8. Grafana → Alerting → Alert rules: 5 правил у стані Pending/Firing; відкрите правило (запит A, Reduce, Threshold,
   «Evaluate every 10s», «Pending period»); Contact points (`lab5-webhook`); `http://localhost:8000/grafana-webhook`
   з отриманими сповіщеннями.
9. Prometheus → Graph: запити з `08_promql_examples.csv` (кожен — окремий скріншот, як вимагає завдання 7),
   зокрема `rate(kafka_server_brokertopicmetrics_messagesinpersec_total[5m])`, `max(kafka_consumergroup_lag)`,
   `histogram_quantile(0.95, sum by (le) (rate(bess_response_time_ms_bucket[5m])))`.
10. `results/REPORT_TABLES.md` — таблиці 3–10 у звіт.

---

## 12. Контрольні питання — підказки (з прив'язкою до цієї роботи)

1. **Prometheus і збір метрик.** Pull-модель: сервер за розкладом (`scrape_interval`) робить HTTP GET на
   `/metrics` кожної цілі (`scrape_configs`), зберігає вибірки у власній TSDB, оцінює правила кожні
   `evaluation_interval`. Тут: експортер BESS — кожну секунду, JMX-агенти Kafka/Cassandra — 5/10 с.
2. **Counter vs Gauge.** Counter лише зростає (скидається при перезапуску) — `bess_regulation_revenue_eur_total`,
   `bess_cycles_total`, `kafka_server_brokertopicmetrics_messagesinpersec_total`; сам по собі не цікавий, цікава
   швидкість (`rate`, `increase`). Gauge — поточне значення, що росте й падає: `bess_soc_percent`,
   `bess_grid_frequency_hz`, `kafka_server_replicamanager_underreplicatedpartitions`. Histogram — розподіл
   (`bess_response_time_ms_bucket{le=...}`, `_sum`, `_count`).
3. **PromQL.** Мова запитів до часових рядів: селектори з мітками, функції над діапазонами, агрегації. Приклад:
   `histogram_quantile(0.95, sum by (station, le) (rate(bess_response_time_ms_bucket[5m])))` — p95 часу відгуку
   по станціях.
4. **rate().** Середня швидкість зростання лічильника за секунду на вікні `[5m]` з урахуванням скидань:
   `rate(kafka_server_brokertopicmetrics_messagesinpersec_total[1m])` — повідомлень/с;
   `rate(bess_regulation_revenue_eur_total[5m]) * 3600` — €/год. `increase()` = `rate()` × тривалість вікна.
5. **`for: 2m`.** Умова має бути істинною безперервно 2 хв (на всіх оцінках), лише тоді алерт стає firing; до того
   — pending. Відсіює короткі сплески. Тут: `for: 10s` для частоти (група оцінюється кожні 2 с, див. розділ 8).
6. **Pending vs Firing.** Pending — умова виконується, але ще не протрималась `for`; сповіщення не надсилаються.
   Firing — протрималась, алерт активний (Prometheus віддає його в Alertmanager, Grafana — у політику сповіщень).
   Якщо умова зникла під час pending — алерт повертається в inactive без сповіщення (так поводяться короткі
   природні провали частоти). `lab.py scenarios` вимірює обидва переходи (таблиця 3).
7. **Критичні метрики енергосистем.** Рівень передачі: повідомлень/с, consumer lag, under-replicated partitions
   Kafka; рівень зберігання: read/write latency, storage load, компакції Cassandra; фізичний рівень: частота,
   напруга, потужність, для BESS — SOC, SOH, температура, час відгуку.
8. **«220 ± 10 кВ».** Як зазначає сама методичка, для низьковольтних мереж мова про 220 В (230 В за ДСТУ EN 50160)
   ± 10 %; занижена напруга — перегрів двигунів, зниження потужності, збої електроніки; завищена — прискорене
   старіння ізоляції, пошкодження обладнання. 220 кВ — це клас напруги магістральних ЛЕП, де допуски свої.
9. **Частота 48 Гц.** Δf = −2 Гц — глибока аварія (нормальний діапазон 50 ± 0,2 Гц, спрацювання автоматичного
   частотного розвантаження в ENTSO-E починається з 49,0 Гц): відключення споживачів АЧР, ризик відключення
   генераторів захистами (≈ 47,5 Гц) і блекауту. BESS у режимі FR видала б повну потужність розряду (повна
   активація вже при −0,2 Гц), алерт `BessFrequencyDeviation` — firing через 10–12 с.
10. **Як Grafana отримує дані з Prometheus.** Через джерело даних типу Prometheus (тут `provisioning/datasources`,
    `access: proxy`): бекенд Grafana надсилає PromQL на `/api/v1/query_range` (панелі) або `/api/v1/query`
    (instant, таблиці, алерти) і перетворює відповідь на data frames. Grafana не зберігає метрики сама.

---

## 13. Чек-лист вимог

| Вимога методички | Де виконано |
|---|---|
| Завдання 1: встановити Prometheus, `prometheus.yml`, цілі | `docker-compose.yml` (prometheus), `prometheus/prometheus.yml`; `lab.py check` → `00_targets.csv` |
| Завдання 2: Python-програма (Kafka producer) з метриками, порт 8000 | `exporter/bess_exporter.py` (топік `bess5-telemetry`, `bess_messages_sent_total`; Counter, Gauge, Histogram, мітки station/mode) |
| Завдання 3: Grafana + джерело даних Prometheus | `docker-compose.yml` (grafana), `grafana/provisioning/datasources/prometheus.yml` |
| Завдання 4: Dashboard (time series, gauge з порогами, stat, legend, units) | `grafana/dashboards/bess-frequency-regulation.json` |
| Загальне завдання: дашборд для Kafka та Cassandra | `grafana/dashboards/infrastructure.json`, `jmx/*.yml`, `docker-compose.lab4-jmx.yml` |
| Завдання 5: alerting rules, `rule_files`, `promtool`, тест алертів | `prometheus/alerts.yml`, `lab.py scenarios` / `infra` → `01_…`, `02_…csv` |
| Завдання 6: алерти в Grafana, Evaluate every / For, точка контакту | `grafana/provisioning/alerting/*.yaml`; часи в таблиці 3 |
| Завдання 7: PromQL-аналіз | `lab.py analysis` → `03_…09_*.csv`, `08_promql_examples.csv` |
| Варіант 10: 20 станцій 10–50 МВт / 20–100 МВт·год, 1 с, базові метрики, знак +charge/−discharge, 4 режими | `exporter/bess_exporter.py`, `00_stations.csv` |
| А, код: частота з відхиленнями, response time, regulation accuracy | Grid (OU + події), `bess_response_time_ms`, `bess_regulation_accuracy_ratio` |
| А, дашборд: grid frequency real-time, BESS response, response time (ms), performance score | панелі 1–5, 11–13, 15–16 дашборду `bess-fr` |
| А, алерти: ±0,1 Гц 10 с; > 100 мс; SOC < 40 / > 85 %; регулювання неефективне | `BessFrequencyDeviation`, `BessSlowResponse`, `BessSocNotOptimal`, `BessRegulationIneffective` (+ дублікати в Grafana) |
| А, аналіз: regulation performance, revenue, response time statistics, optimal SOC range | `05_regulation.csv`, `06_revenue.csv`, `04_response_time.csv`, `07_soc_bins.csv` |
| Звіт: аналіз метрик | `results/REPORT_TABLES.md` + скріншоти (розділ 11) |
| Контрольні питання | розділ 12 |

---

## 14. Можливі проблеми

- **Ціль `kafka-jmx`/`cassandra-jmx` DOWN** — агент не підключено: `docker inspect -f '{{json .Config.Entrypoint}}'
  bess4-kafka` (і `bess4-cassandra`) має містити `javaagent`. Чи є `jmx/jmx_prometheus_javaagent.jar`? Лог: `docker logs bess4-kafka | head`.
- **«Address already in use» у `docker exec … kafka-*.sh`** — означає, що `KAFKA_OPTS` потрапив у змінні
  середовища контейнера; агент має задаватися лише в команді (див. коментар у `docker-compose.lab4-jmx.yml`).
- **kafka-exporter перезапускається** — він завершується, якщо брокер недоступний під час старту
  (`restart: unless-stopped` повторює спробу).
- **`KafkaConsumerLagHigh` для старих груп ЛР4** — групи попередніх запусків, що мають закомічені офсети на
  поточних топіках, показують зростаючий lag. Видалити: `docker exec bess4-kafka /opt/kafka/bin/kafka-consumer-groups.sh
  --bootstrap-server localhost:19092 --delete --group <назва>`.
- **Порожні панелі Cassandra-таблиць** — метрики таблиць з'являються після перших записів у `bess_stream`
  (запустіть `lab.py load`).
