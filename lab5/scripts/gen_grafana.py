#!/usr/bin/env python3
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DS = {"type": "prometheus", "uid": "prometheus"}
FR_ONLY = 'and on (station) bess_mode{mode="frequency_regulation"} == 1'

def tgt(expr, legend="", ref="A", instant=False, fmt=None, interval=None):
    t = {"refId": ref, "datasource": DS, "expr": expr, "legendFormat": legend, "range": not instant, "instant": instant}
    if fmt:
        t["format"] = fmt
    if interval:
        t["interval"] = interval
    return t

def steps(*pairs):
    it = iter(pairs)
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in zip(it, it)]}

def panel(pid, ptype, title, x, y, w, h, targets, desc="", unit=None, th=None, mn=None, mx=None, decimals=None,
          custom=None, options=None, overrides=None, mappings=None, interval=None, transformations=None):
    d = {}
    if unit:
        d["unit"] = unit
    if th:
        d["thresholds"] = th
    if mn is not None:
        d["min"] = mn
    if mx is not None:
        d["max"] = mx
    if decimals is not None:
        d["decimals"] = decimals
    if custom:
        d["custom"] = custom
    if mappings:
        d["mappings"] = mappings
    if "color" not in d and ptype in ("stat", "gauge", "bargauge"):
        d["color"] = {"mode": "thresholds"}
    p = {"id": pid, "type": ptype, "title": title, "description": desc, "datasource": DS,
         "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
         "fieldConfig": {"defaults": d, "overrides": overrides or []}, "options": options or {}}
    if interval:
        p["interval"] = interval
    if transformations:
        p["transformations"] = transformations
    return p

def row(pid, title, y):
    return {"id": pid, "type": "row", "title": title, "collapsed": False, "panels": [],
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}}

REDUCE_LAST = {"calcs": ["lastNotNull"], "fields": "", "values": False}

def ts(pid, title, x, y, w, h, targets, desc="", unit=None, th=None, th_style="off", stack=False, **kw):
    custom = {"lineWidth": 1, "fillOpacity": 10 if stack else 0, "showPoints": "never", "spanNulls": False,
              "thresholdsStyle": {"mode": th_style}}
    if stack:
        custom["stacking"] = {"mode": "normal", "group": "A"}
    custom.update(kw.pop("custom", {}))
    opts = {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"}}
    return panel(pid, "timeseries", title, x, y, w, h, targets, desc, unit, th, custom=custom, options=opts, **kw)

def stat(pid, title, x, y, w, h, targets, desc="", unit=None, th=None, color_mode="value", graph="area",
         text_mode="auto", **kw):
    opts = {"reduceOptions": REDUCE_LAST, "colorMode": color_mode, "graphMode": graph, "textMode": text_mode,
            "orientation": "auto", "justifyMode": "auto", "wideLayout": True}
    return panel(pid, "stat", title, x, y, w, h, targets, desc, unit, th, options=opts, **kw)

def gauge(pid, title, x, y, w, h, targets, desc="", unit=None, th=None, **kw):
    opts = {"reduceOptions": REDUCE_LAST, "showThresholdLabels": False, "showThresholdMarkers": True}
    return panel(pid, "gauge", title, x, y, w, h, targets, desc, unit, th, options=opts, **kw)

def bargauge(pid, title, x, y, w, h, targets, desc="", unit=None, th=None, **kw):
    opts = {"reduceOptions": REDUCE_LAST, "orientation": "horizontal", "displayMode": "gradient",
            "showUnfilled": True, "valueMode": "color", "namePlacement": "left", "sizing": "auto"}
    return panel(pid, "bargauge", title, x, y, w, h, targets, desc, unit, th, options=opts, **kw)

def dashboard(uid, title, desc, tags, panels, templating=None, annotations=None, refresh="5s", time_from="now-15m"):
    ann = [{"builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True, "hide": True,
            "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts", "type": "dashboard"}]
    ann += annotations or []
    return {"uid": uid, "title": title, "description": desc, "tags": tags, "timezone": "browser",
            "editable": True, "graphTooltip": 1, "refresh": refresh, "schemaVersion": 39, "version": 1,
            "time": {"from": time_from, "to": "now"},
            "timepicker": {"refresh_intervals": ["1s", "5s", "10s", "30s", "1m", "5m"]},
            "annotations": {"list": ann}, "templating": {"list": templating or []}, "links": [], "panels": panels}

FR_UID = "bess-fr"
P_FREQ, P_RT, P_SCORE, P_SOC = 2, 11, 16, 21
ST = '{station=~"$station"}'

def bess_dashboard():
    freq_th = steps("red", None, "orange", 49.8, "green", 49.9, "orange", 50.1, "red", 50.2)
    score_th = steps("red", None, "orange", 0.4, "green", 0.75)
    soc_th = steps("red", None, "green", 40, "red", 85.01)
    p = []
    y = 0
    p.append(row(100, "Частота мережі", y)); y += 1
    p.append(stat(1, "Частота мережі зараз", 0, y, 4, 6, [tgt("avg(bess_grid_frequency_hz)", "f")],
                  "Середнє вимірювань частоти 20 станцій. Зелений: 49,9–50,1 Гц; помаранчевий: до ±0,2 Гц; червоний: далі.",
                  unit="hertz", th=freq_th, decimals=3, color_mode="background"))
    p.append(gauge(3, "Відхилення частоти від 50 Гц", 4, y, 4, 6, [tgt("(avg(bess_grid_frequency_hz) - 50) * 1000", "Δf")],
                   "Δf у міліГерцах. Повна активація регулювальної потужності — при ±200 мГц, нечутливість — ±10 мГц.",
                   unit="suffix: мГц", th=steps("red", None, "orange", -200, "green", -100, "orange", 100, "red", 200),
                   mn=-250, mx=250, decimals=0))
    p.append(ts(P_FREQ, "Частота мережі (реальний час)", 8, y, 16, 6,
                [tgt("avg(bess_grid_frequency_hz)", "Частота (середнє по станціях)", interval="1s"),
                 tgt("min(bess_grid_frequency_hz)", "мінімум по станціях", "B", interval="1s"),
                 tgt("max(bess_grid_frequency_hz)", "максимум по станціях", "C", interval="1s")],
                "Червоні зони — поза межами ±0,1 Гц (поріг алерту «Відхилення частоти», 10 с).",
                unit="hertz", th=steps("red", None, "transparent", 49.9, "red", 50.1), th_style="line+area",
                decimals=3, custom={"axisSoftMin": 49.8, "axisSoftMax": 50.2}, interval="1s"))
    y += 6

    p.append(row(101, "Відгук BESS", y)); y += 1
    p.append(ts(4, "Потужність станцій у режимі регулювання, МВт (+ заряд / − розряд)", 0, y, 12, 8,
                [tgt(f"bess_power_mw{ST} {FR_ONLY}", "{{station}}", interval="1s")],
                "Знак за методичкою: додатна потужність — заряд (поглинання надлишку, f > 50 Гц), "
                "від'ємна — розряд (підтримка мережі, f < 50 Гц).", unit="suffix: МВт", interval="1s"))
    p.append(ts(5, "Відповідь флоту: уставка vs фактична потужність", 12, y, 12, 8,
                [tgt(f"sum(bess_power_setpoint_mw{ST} {FR_ONLY})", "Уставка регулятора, МВт", interval="1s"),
                 tgt(f"sum(bess_power_mw{ST} {FR_ONLY})", "Фактична потужність, МВт", "B", interval="1s"),
                 tgt("(avg(bess_grid_frequency_hz) - 50) * 1000", "Δf, мГц", "C", interval="1s")],
                "Регулювання за статизмом: уставка = −P_рег · Δf / 0,2 Гц (з урахуванням знака заряд/розряд). "
                "Права вісь — відхилення частоти.", unit="suffix: МВт", interval="1s",
                overrides=[{"matcher": {"id": "byName", "options": "Δf, мГц"},
                            "properties": [{"id": "custom.axisPlacement", "value": "right"},
                                           {"id": "unit", "value": "suffix: мГц"},
                                           {"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [10, 10]}}]}]))
    y += 8
    q = 'sum by (le) (rate(bess_response_time_ms_bucket{station=~"$station"}[30s]))'
    p.append(ts(P_RT, "Час відгуку BESS, мс (p50 / p95 / p99 по флоту, вікно 30 с)", 0, y, 12, 8,
                [tgt(f"histogram_quantile(0.50, {q})", "p50"), tgt(f"histogram_quantile(0.95, {q})", "p95", "B"),
                 tgt(f"histogram_quantile(0.99, {q})", "p99", "C")],
                "Час від отримання нової уставки до досягнення 90 % потрібної зміни потужності (гістограма "
                "bess_response_time_ms). Червона лінія — поріг 100 мс.",
                unit="ms", th=steps("green", None, "red", 100), th_style="line", decimals=0))
    p.append(bargauge(12, "p95 часу відгуку за 5 хв по станціях", 12, y, 6, 8,
                      [tgt('histogram_quantile(0.95, sum by (station, le) (rate(bess_response_time_ms_bucket{station=~"$station"}[5m])))',
                           "{{station}}", instant=True)],
                      "Станції з p95 > 100 мс — кандидати на алерт «Повільний відгук».",
                      unit="ms", th=steps("green", None, "orange", 80, "red", 100), mn=0, mx=300, decimals=0))
    p.append(panel(13, "heatmap", "Розподіл часу відгуку (кількість за 1 хв)", 18, y, 6, 8,
                   [tgt('sum by (le) (increase(bess_response_time_ms_bucket{station=~"$station"}[1m]))', "{{le}}",
                        fmt="heatmap", interval="15s")],
                   "Теплова карта бакетів гістограми: по вертикалі — межі бакетів (мс), колір — кількість відгуків.",
                   options={"calculate": False, "cellGap": 1, "yAxis": {"axisPlacement": "left", "unit": "ms"},
                            "color": {"mode": "scheme", "scheme": "Oranges", "steps": 64, "exponent": 0.5},
                            "rowsFrame": {"layout": "auto"}, "tooltip": {"mode": "single", "yHistogram": False},
                            "legend": {"show": True}, "cellValues": {}, "filterValues": {"le": 1e-9}},
                   custom={"scaleDistribution": {"type": "linear"}}))
    y += 8

    p.append(row(102, "Якість регулювання та дохід", y)); y += 1
    p.append(gauge(15, "Performance score флоту", 0, y, 4, 7, [tgt(f"avg(bess_performance_score{ST})", "score")],
                   "Середній performance score станцій у режимі регулювання. score = 0,5·точність + 0,3·затримка + "
                   "0,2·готовність за SOC, ковзне середнє 60 с. < 0,75 — неефективне регулювання, < 0,4 — дискваліфікація.",
                   th=score_th, mn=0, mx=1, decimals=2))
    p.append(bargauge(P_SCORE, "Performance score по станціях (60 с)", 4, y, 8, 7,
                      [tgt(f"bess_performance_score{ST}", "{{station}}", instant=True)],
                      "Поріг алерту «Регулювання неефективне» — 0,75 протягом 1 хв.", th=score_th, mn=0, mx=1, decimals=2))
    p.append(ts(17, "Точність регулювання (ковзне середнє 1 хв)", 12, y, 12, 7,
                [tgt(f"avg_over_time(bess_regulation_accuracy_ratio{ST}[1m])", "{{station}}")],
                "Точність = 1 − |P_факт − P_уставка| / max(|P_уставка|, 0,2·P_рег).",
                unit="percentunit", decimals=1, custom={"axisSoftMin": 0.5}))
    y += 7
    p.append(stat(18, "Дохід від регулювання за обраний період", 0, y, 4, 6,
                  [tgt(f"sum(increase(bess_regulation_revenue_eur_total{ST}[$__range]))", "EUR", instant=True)],
                  "Припущення: оплата регулювальної потужності 15 EUR/МВт/год × performance score (0 при score < 0,4).",
                  unit="currencyEUR", decimals=0, graph="none", th=steps("blue", None)))
    p.append(stat(19, "Поточна швидкість доходу", 4, y, 4, 6,
                  [tgt(f"sum(rate(bess_regulation_revenue_eur_total{ST}[5m])) * 3600", "EUR/год")],
                  "EUR за годину за поточної якості регулювання.", unit="suffix: €/год", decimals=0,
                  th=steps("blue", None)))
    p.append(ts(20, "Дохід по станціях, €/год", 8, y, 16, 6,
                [tgt(f"sum by (station) (rate(bess_regulation_revenue_eur_total{ST}[5m])) * 3600", "{{station}}")],
                "Швидкість нарахування доходу; провали — зниження performance score.", unit="suffix: €/год",
                stack=True))
    y += 6

    p.append(row(103, "Стан батарей", y)); y += 1
    p.append(bargauge(P_SOC, "SOC по станціях, % (оптимально 40–85 %)", 0, y, 8, 10,
                      [tgt(f"bess_soc_percent{ST}", "{{station}}", instant=True)],
                      "Червоний — поза оптимальним діапазоном 40–85 % (алерт «SOC не оптимальний» для станцій у режимі FR).",
                      unit="percent", th=soc_th, mn=0, mx=100, decimals=1))
    p.append(ts(22, "SOC, %", 8, y, 8, 10, [tgt(f"bess_soc_percent{ST}", "{{station}}")],
                "Червоні зони — SOC < 40 % або > 85 %.", unit="percent",
                th=steps("red", None, "transparent", 40, "red", 85), th_style="line+area", mn=0, mx=100))
    table_q = [("A", "max by (station, mode) (bess_mode == 1)"),
               ("B", f"max by (station) (bess_soc_percent{ST})"),
               ("C", f"max by (station) (bess_soh_percent{ST})"),
               ("D", f"max by (station) (bess_temperature_celsius{ST})"),
               ("E", f"max by (station) (bess_cycles_total{ST})"),
               ("F", f"max by (station) (bess_rated_power_mw{ST})"),
               ("G", f"max by (station) (bess_capacity_mwh{ST})")]
    p.append(panel(23, "table", "Стан станцій", 16, y, 8, 10,
                   [tgt(e, "", r, instant=True, fmt="table") for r, e in table_q],
                   "Режим, SOC, SOH, температура, кількість циклів, номінальні потужність і ємність.",
                   options={"showHeader": True, "cellHeight": "sm", "sortBy": [{"displayName": "Станція", "desc": False}]},
                   custom={"align": "auto", "cellOptions": {"type": "auto"}},
                   transformations=[
                       {"id": "merge", "options": {}},
                       {"id": "organize", "options": {
                           "excludeByName": {"Time": True, "Value #A": True},
                           "indexByName": {"station": 0, "mode": 1, "Value #B": 2, "Value #C": 3, "Value #D": 4,
                                           "Value #E": 5, "Value #F": 6, "Value #G": 7},
                           "renameByName": {"station": "Станція", "mode": "Режим", "Value #B": "SOC, %",
                                            "Value #C": "SOH, %", "Value #D": "Темп., °C", "Value #E": "Цикли",
                                            "Value #F": "P ном., МВт", "Value #G": "Ємність, МВт·год"}}}],
                   decimals=1))
    y += 10
    p.append(ts(24, "Температура, °C", 0, y, 12, 7, [tgt(f"bess_temperature_celsius{ST}", "{{station}}")],
                "Температура модулів: навколишнє середовище + втрати, пропорційні |P|.", unit="celsius"))
    p.append(ts(25, "Потужність усіх станцій (усі режими), МВт", 12, y, 12, 7,
                [tgt(f"bess_power_mw{ST}", "{{station}}")],
                "peak_shaving / arbitrage працюють за добовим графіком, standby — 0.", unit="suffix: МВт"))
    y += 7

    p.append(row(105, "Телеметрія в Kafka (producer експортера)", y)); y += 1
    p.append(ts(28, "Повідомлень за секунду", 0, y, 12, 7,
                [tgt('sum(rate(bess_messages_sent_total{station=~"$station", status="success"}[5m]))', "відправлено (success)"),
                 tgt('sum(rate(bess_messages_sent_total{station=~"$station", status="error"}[5m]))', "помилки (error)", "B"),
                 tgt('sum(rate(kafka_server_brokertopicmetrics_messagesinpersec_total{topic="bess5-telemetry"}[5m]))',
                     "прийнято брокером (JMX)", "C")],
                "Лічильник bess_messages_sent_total експортера (аналог energy_messages_sent_total методички) і незалежна "
                "перевірка: скільки повідомлень топіка bess5-telemetry бачить сам брокер. Очікувано 20 станцій × 1 повідомлення/с.",
                unit="ops", mn=0))
    p.append(stat(29, "Відправлено за обраний період", 12, y, 6, 7,
                  [tgt('sum(increase(bess_messages_sent_total{station=~"$station", status="success"}[$__range]))', "success", instant=True)],
                  "Повідомлення, підтверджені брокером (acks=all).", decimals=0, graph="none", th=steps("blue", None)))
    p.append(stat(30, "Помилок відправлення за обраний період", 18, y, 6, 7,
                  [tgt('sum(increase(bess_messages_sent_total{station=~"$station", status="error"}[$__range]))', "error", instant=True)],
                  "Повідомлення, які не вдалося доставити в Kafka.", decimals=0, graph="none",
                  th=steps("green", None, "red", 1)))
    y += 7

    p.append(row(104, "Алерти", y)); y += 1
    p.append({"id": 26, "type": "alertlist", "title": "Алерти Grafana (pending / firing)",
              "description": "Grafana-managed правила з provisioning/alerting/bess-rules.yaml. Алерти Prometheus — на http://localhost:9090/alerts.",
              "gridPos": {"x": 0, "y": y, "w": 12, "h": 8},
              "options": {"viewMode": "list", "groupMode": "default", "groupBy": [], "maxItems": 20, "sortOrder": 1,
                          "dashboardAlerts": False, "alertName": "", "alertInstanceLabelFilter": "",
                          "stateFilter": {"firing": True, "pending": True, "noData": False, "normal": False,
                                          "error": True}}})
    p.append(stat(27, "Кількість станцій за режимами", 12, y, 12, 8,
                  [tgt("sum by (mode) (bess_mode)", "{{mode}}")], "Мітка mode метрики bess_mode.",
                  th=steps("blue", None), graph="none", text_mode="value_and_name", decimals=0))

    templ = [{"name": "station", "label": "Станція", "type": "query", "datasource": DS,
              "definition": "label_values(bess_soc_percent, station)",
              "query": {"query": "label_values(bess_soc_percent, station)", "refId": "StandardVariableQuery"},
              "refresh": 2, "includeAll": True, "multi": True, "allValue": ".*", "sort": 1,
              "current": {"selected": True, "text": ["All"], "value": ["$__all"]}, "options": [], "hide": 0}]
    ann = [{"name": "Примусові сценарії", "datasource": DS, "enable": True, "iconColor": "orange",
            "expr": "bess_scenario_active == 1", "step": "5s", "titleFormat": "Сценарій {{scenario}}",
            "textFormat": "{{station}}", "tagKeys": "scenario,station", "useValueForTime": False}]
    return dashboard(FR_UID, "BESS — регулювання частоти (ЛР5, варіант 10, підваріант А)",
                     "20 BESS-станцій: частота мережі, відгук на регулювання, час відгуку, performance score, дохід, SOC.",
                     ["lab5", "bess", "frequency-regulation"], p, templ, ann)

INFRA_UID = "bess-infra"
P_LAG = 11

def infra_dashboard():
    p = []
    y = 0
    p.append(row(100, "Стан цілей моніторингу", y)); y += 1
    p.append(stat(1, "Цілі Prometheus (up)", 0, y, 24, 4, [tgt("up", "{{job}}")],
                  "1 — Prometheus успішно зібрав метрики з цілі, 0 — ціль недоступна.",
                  th=steps("red", None, "green", 1), color_mode="background", graph="none", text_mode="value_and_name",
                  mappings=[{"type": "value", "options": {"0": {"text": "DOWN", "color": "red", "index": 0},
                                                          "1": {"text": "UP", "color": "green", "index": 1}}}]))
    y += 4

    p.append(row(101, "Kafka (брокер lab 4, JMX exporter + kafka-exporter)", y)); y += 1
    p.append(ts(2, "Повідомлень за секунду по топіках", 0, y, 12, 8,
                [tgt('sum by (topic) (rate(kafka_server_brokertopicmetrics_messagesinpersec_total{topic!~"__.*"}[1m]))', "{{topic}}")],
                "rate() від лічильника kafka_server_brokertopicmetrics_messagesinpersec_total (Count метра MessagesInPerSec).",
                unit="ops"))
    p.append(ts(3, "Трафік брокера: вхід / вихід", 12, y, 12, 8,
                [tgt("sum(rate(kafka_server_brokertopicmetrics_bytesinpersec_total[1m]))", "вхід"),
                 tgt("sum(rate(kafka_server_brokertopicmetrics_bytesoutpersec_total[1m]))", "вихід", "B")],
                unit="Bps"))
    y += 8
    small = [
        (4, "Under-replicated partitions", "sum(kafka_server_replicamanager_underreplicatedpartitions)", steps("green", None, "red", 1)),
        (5, "Активних контролерів", "sum(kafka_controller_kafkacontroller_activecontrollercount)", steps("red", None, "green", 1, "red", 2)),
        (6, "Offline partitions", "sum(kafka_controller_kafkacontroller_offlinepartitionscount)", steps("green", None, "red", 1)),
        (7, "Партицій на брокері", "sum(kafka_server_replicamanager_partitioncount)", steps("blue", None)),
        (8, "Consumer groups", "sum(kafka_coordinator_group_groupmetadatamanager_numgroups)", steps("blue", None)),
    ]
    for i, (pid, title, expr, th) in enumerate(small):
        p.append(stat(pid, title, i * 4, y, 4, 4, [tgt(expr, title)], th=th, graph="none", decimals=0))
    p.append(stat(9, "Вільність обробників запитів", 20, y, 4, 4,
                  [tgt("avg(kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent) / 2", "idle")],
                  "RequestHandlerAvgIdlePercent: 100 % — простоюють, < 30 % — брокер перевантажений. Ділення на 2: у "
                  "combined-режимі KRaft (broker + controller в одному процесі) обидва пули пишуть в один метр, і він сягає 200 %.",
                  unit="percentunit", th=steps("red", None, "orange", 0.3, "green", 0.5), graph="none"))
    y += 4
    req = "Produce|FetchConsumer|Fetch|OffsetCommit|InitProducerId|AddPartitionsToTxn|AddOffsetsToTxn|TxnOffsetCommit|EndTxn|WriteTxnMarkers"
    p.append(ts(10, "Затримка запитів у брокері (TotalTimeMs p99), мс", 0, y, 12, 8,
                [tgt(f'kafka_network_requestmetrics_totaltimems{{percentile="p99", request=~"{req}"}}', "{{request}}")],
                "Включно з транзакційними запитами exactly_once_v2 (InitProducerId, AddPartitionsToTxn, EndTxn, WriteTxnMarkers). "
                "Fetch-запити містять очікування fetch.max.wait.ms, тому їх p99 ≈ 500 мс — це норма.", unit="ms"))
    p.append(ts(P_LAG, "Consumer lag по групах (kafka_consumergroup_lag)", 12, y, 12, 8,
                [tgt("sum by (consumergroup) (kafka_consumergroup_lag)", "{{consumergroup}}")],
                "Сума відставання по партиціях. Поріг алерту — 1000 повідомлень протягом 1 хв.",
                th=steps("green", None, "red", 1000), th_style="line", decimals=0))
    y += 8
    p.append(ts(12, "Запитів за секунду за типом", 0, y, 12, 8,
                [tgt(f'sum by (request) (rate(kafka_network_requestmetrics_requests_total{{request=~"{req}"}}[1m]))', "{{request}}")],
                unit="reqps"))
    p.append(panel(13, "table", "Lag по партиціях", 12, y, 12, 8,
                   [tgt("sum by (consumergroup, topic, partition) (kafka_consumergroup_lag)", "", instant=True, fmt="table")],
                   options={"showHeader": True, "cellHeight": "sm", "sortBy": [{"displayName": "Lag", "desc": True}]},
                   transformations=[{"id": "organize", "options": {"excludeByName": {"Time": True},
                                                                   "renameByName": {"consumergroup": "Група", "topic": "Топік",
                                                                                    "partition": "Партиція", "Value": "Lag"}}}],
                   decimals=0))
    y += 8

    p.append(row(102, "Cassandra (вузол lab 4, JMX exporter)", y)); y += 1
    p.append(ts(14, "Запити клієнтів за секунду", 0, y, 12, 8,
                [tgt('sum by (operation) (rate(cassandra_clientrequest_requests_total{operation=~"Read|Write|RangeSlice"}[1m]))', "{{operation}}")],
                "Координаторські запити (ClientRequest Latency.Count).", unit="reqps"))
    p.append(ts(15, "Затримка запитів клієнтів, мс", 12, y, 12, 8,
                [tgt('cassandra_clientrequest_latency_ms{operation=~"Read|Write", percentile=~"p50|p99"}', "{{operation}} {{percentile}}")],
                "Поріг алерту «Висока затримка читання» — p99 > 50 мс протягом 2 хв.", unit="ms",
                th=steps("green", None, "red", 50), th_style="line"))
    y += 8
    p.append(ts(16, "cassandra_table_writelatency (p99) по таблицях, мс", 0, y, 12, 7,
                [tgt('cassandra_table_writelatency{percentile="p99"}', "{{table}}")], unit="ms"))
    p.append(ts(17, "cassandra_table_readlatency (p99) по таблицях, мс", 12, y, 12, 7,
                [tgt('cassandra_table_readlatency{percentile="p99"}', "{{table}}")], unit="ms"))
    y += 7
    p.append(stat(18, "Дані на диску (cassandra_storage_load)", 0, y, 4, 5,
                  [tgt("sum(cassandra_storage_load)", "load")], unit="bytes", th=steps("blue", None)))
    p.append(stat(19, "Компакцій у черзі", 4, y, 4, 5, [tgt("sum(cassandra_compaction_pendingtasks)", "pending")],
                  th=steps("green", None, "orange", 5, "red", 20), decimals=0))
    p.append(stat(20, "Відкинутих повідомлень за 5 хв", 8, y, 4, 5,
                  [tgt("sum(increase(cassandra_droppedmessage_dropped_total[5m]))", "dropped")],
                  "Dropped messages — запити, що не виконані вчасно (перевантаження вузла).",
                  th=steps("green", None, "red", 1), decimals=0, graph="none"))
    p.append(bargauge(21, "Live SSTables по таблицях", 12, y, 12, 5,
                      [tgt("sum by (table) (cassandra_table_livesstablecount)", "{{table}}", instant=True)],
                      th=steps("green", None, "orange", 20, "red", 50), decimals=0))
    y += 5
    p.append(ts(22, "Пули потоків: задачі в черзі (pending)", 0, y, 12, 7,
                [tgt("cassandra_threadpools_pendingtasks", "{{pool}}")], decimals=0))
    p.append(ts(25, "Таблиці: записів / читань за секунду", 12, y, 12, 7,
                [tgt("sum by (table) (rate(cassandra_table_write_requests_total[1m]))", "запис {{table}}"),
                 tgt("sum by (table) (rate(cassandra_table_read_requests_total[1m]))", "читання {{table}}", "B")],
                unit="reqps"))
    y += 7

    p.append(row(103, "JVM (Kafka і Cassandra)", y)); y += 1
    p.append(ts(23, "Heap JVM: використано / максимум", 0, y, 12, 7,
                [tgt('sum by (job) (jvm_memory_used_bytes{area="heap", job=~"kafka-jmx|cassandra-jmx"})', "{{job}} used"),
                 tgt('sum by (job) (jvm_memory_max_bytes{area="heap", job=~"kafka-jmx|cassandra-jmx"})', "{{job}} max", "B")],
                unit="bytes"))
    p.append(ts(24, "Частка часу в GC", 12, y, 12, 7,
                [tgt('sum by (job) (rate(jvm_gc_collection_seconds_sum{job=~"kafka-jmx|cassandra-jmx"}[1m]))', "{{job}}")],
                unit="percentunit"))
    return dashboard(INFRA_UID, "Інфраструктура — Kafka та Cassandra (ЛР5)",
                     "Брокер Kafka 3.9.1 і вузол Cassandra 4.1 із ЛР4: пропускна здатність, затримки, реплікація, lag, компакції, JVM.",
                     ["lab5", "kafka", "cassandra"], p, refresh="10s", time_from="now-30m")

def q_block(expr):
    return [
        {"refId": "A", "relativeTimeRange": {"from": 600, "to": 0}, "datasourceUid": "prometheus",
         "model": {"refId": "A", "datasource": DS, "expr": expr, "instant": True, "range": False,
                   "intervalMs": 1000, "maxDataPoints": 43200}},
        {"refId": "B", "datasourceUid": "__expr__",
         "model": {"refId": "B", "type": "reduce", "datasource": {"type": "__expr__", "uid": "__expr__"},
                   "expression": "A", "reducer": "last", "settings": {"mode": ""}}},
    ]

def threshold(ev_type, params):
    return {"refId": "C", "datasourceUid": "__expr__",
            "model": {"refId": "C", "type": "threshold", "datasource": {"type": "__expr__", "uid": "__expr__"},
                      "expression": "B",
                      "conditions": [{"evaluator": {"type": ev_type, "params": params}, "operator": {"type": "and"},
                                      "query": {"params": ["C"]}, "reducer": {"type": "last", "params": []},
                                      "type": "query"}]}}

def rule(uid, title, expr, ev_type, params, for_, severity, summary, description, dash, panel_id, no_data="OK"):
    return {"uid": uid, "title": title, "condition": "C", "data": q_block(expr) + [threshold(ev_type, params)],
            "noDataState": no_data, "execErrState": "Error", "for": for_, "isPaused": False,
            "annotations": {"summary": summary, "description": description,
                            "__dashboardUid__": dash, "__panelId__": str(panel_id)},
            "labels": {"severity": severity, "system": "bess" if dash == FR_UID else "kafka", "source": "grafana"}}

def grafana_rules():
    bess = [
        rule("bess-freq-deviation", "BESS: відхилення частоти > ±0,1 Гц (10 с)",
             "abs(avg(bess_grid_frequency_hz) - 50)", "gt", [0.1], "10s", "critical",
             "Відхилення частоти мережі понад ±0,1 Гц",
             "|f − 50| = {{ humanize $values.B.Value }} Гц протягом щонайменше 10 с.", FR_UID, P_FREQ),
        rule("bess-slow-response", "BESS: повільний відгук > 100 мс",
             "histogram_quantile(0.95, sum by (station, le) (rate(bess_response_time_ms_bucket[1m]))) > 0",
             "gt", [100], "30s", "warning", "Повільний відгук BESS (p95 > 100 мс)",
             "Станція {{ $labels.station }}: p95 часу відгуку за 1 хв — {{ humanize $values.B.Value }} мс.", FR_UID, P_RT),
        rule("bess-soc-not-optimal", "BESS: SOC не оптимальний (< 40 % або > 85 %)",
             f"bess_soc_percent {FR_ONLY}", "outside_range", [40, 85], "1m", "warning",
             "SOC поза діапазоном 40–85 %",
             "Станція {{ $labels.station }} (режим регулювання частоти): SOC {{ humanize $values.B.Value }} %.", FR_UID, P_SOC),
        rule("bess-regulation-ineffective", "BESS: регулювання неефективне (score < 0,75)",
             f"bess_performance_score {FR_ONLY}", "lt", [0.75], "1m", "critical",
             "Performance score нижче 0,75",
             "Станція {{ $labels.station }}: performance score {{ humanize $values.B.Value }} протягом 1 хв.", FR_UID, P_SCORE),
    ]
    infra = [
        rule("kafka-consumer-lag", "Kafka: consumer lag > 1000 (1 хв)",
             "sum by (consumergroup) (kafka_consumergroup_lag)", "gt", [1000], "1m", "warning",
             "Великий consumer lag",
             "Група {{ $labels.consumergroup }} відстає на {{ humanize $values.B.Value }} повідомлень.", INFRA_UID, P_LAG),
    ]
    return {"apiVersion": 1, "groups": [
        {"orgId": 1, "name": "bess-frequency-regulation", "folder": "BESS Lab5 Alerts", "interval": "10s", "rules": bess},
        {"orgId": 1, "name": "infrastructure", "folder": "BESS Lab5 Alerts", "interval": "10s", "rules": infra},
    ]}

def to_yaml(obj, indent=0):
    sp = "  " * indent
    out = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, (dict, list)) and v:
                out.append(f"{sp}{k}:")
                out.append(to_yaml(v, indent + 1))
            else:
                out.append(f"{sp}{k}: {scalar(v)}")
    elif isinstance(obj, list):
        for v in obj:
            if isinstance(v, dict) and v:
                inner = to_yaml(v, indent + 1).split("\n")
                out.append(f"{sp}- {inner[0].lstrip()}")
                out.extend(inner[1:])
            elif isinstance(v, list) and v:
                out.append(f"{sp}-")
                out.append(to_yaml(v, indent + 1))
            else:
                out.append(f"{sp}- {scalar(v)}")
    return "\n".join(out)

def scalar(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, dict):
        return "{}"
    if isinstance(v, list):
        return "[]"
    return json.dumps(v, ensure_ascii=False)

def main():
    out = ROOT / "grafana" / "dashboards"
    out.mkdir(parents=True, exist_ok=True)
    for name, d in (("bess-frequency-regulation.json", bess_dashboard()), ("infrastructure.json", infra_dashboard())):
        (out / name).write_text(json.dumps(d, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"wrote grafana/dashboards/{name} ({len(d['panels'])} panels)")
    rules = ROOT / "grafana" / "provisioning" / "alerting" / "bess-rules.yaml"
    header = ("# Grafana-managed alert rules (task 6). GENERATED by scripts/gen_grafana.py - edit the script, not this file.\n"
              "# Each rule: A = PromQL query (instant), B = reduce(last), C = threshold -> condition C.\n"
              "# __dashboardUid__/__panelId__ attach the rule to a dashboard panel (same as 'Create alert rule from this panel').\n")
    rules.write_text(header + to_yaml(grafana_rules()) + "\n", encoding="utf-8")
    print("wrote grafana/provisioning/alerting/bess-rules.yaml")

if __name__ == "__main__":
    main()
