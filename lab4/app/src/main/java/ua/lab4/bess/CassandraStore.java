package ua.lab4.bess;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import ua.lab4.bess.model.BessEvent;
import ua.lab4.bess.model.FrAgg;
import ua.lab4.bess.model.HealthState;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

public final class CassandraStore implements AutoCloseable {
    public final CqlSession session;
    private final DefaultConsistencyLevel cl;
    private PreparedStatement insEvent;
    private PreparedStatement insEventByType;
    private PreparedStatement insFr;
    private PreparedStatement insHealth;
    private PreparedStatement selFr;
    private PreparedStatement selEvents;
    private PreparedStatement selEventsByType;

    private CassandraStore(CqlSession session) {
        this.session = session;
        this.cl = DefaultConsistencyLevel.valueOf(Env.str("CASSANDRA_CONSISTENCY", "LOCAL_QUORUM"));
    }

    public static CassandraStore connect() throws InterruptedException {
        List<InetSocketAddress> points = new ArrayList<>();
        for (String hp : Env.CASSANDRA_CONTACT_POINTS.split(",")) {
            String[] parts = hp.trim().split(":");
            points.add(new InetSocketAddress(parts[0], parts.length > 1 ? Integer.parseInt(parts[1]) : 9042));
        }
        DriverConfigLoader loader = DriverConfigLoader.programmaticBuilder()
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(10))
                .build();
        while (true) {
            CqlSession s = null;
            try {
                s = CqlSession.builder()
                        .addContactPoints(points)
                        .withLocalDatacenter(Env.CASSANDRA_DC)
                        .withConfigLoader(loader)
                        .build();
                CassandraStore store = new CassandraStore(s);
                store.prepare();
                return store;
            } catch (RuntimeException e) {
                if (s != null) {
                    s.close();
                }
                System.out.println("{\"event\":\"waiting_for_cassandra\",\"error\":" + Json.write(String.valueOf(e.getMessage())) + "}");
                Thread.sleep(5000);
            }
        }
    }

    private void prepare() {
        String ks = Env.KEYSPACE + ".";
        insEvent = session.prepare("INSERT INTO " + ks + "bess_event_log (bess_id, day, event_ts, event_id, event_type, "
                + "severity, rule, value, payload) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)");
        insEventByType = session.prepare("INSERT INTO " + ks + "bess_events_by_type (event_type, day, event_ts, bess_id, "
                + "event_id, severity, rule, value, payload) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)");
        insFr = session.prepare("INSERT INTO " + ks + "freq_response_1m (bess_id, day, window_start, window_end, samples, "
                + "fr_samples, avg_power_kw, min_power_kw, max_power_kw, energy_charged_kwh, energy_discharged_kwh, "
                + "energy_throughput_kwh, avg_freq, min_freq, max_freq, regulation_accuracy_pct, freq_events, responses, "
                + "avg_response_ms, max_response_ms, soc_end, max_temp, anomalies) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
        insHealth = session.prepare("INSERT INTO " + ks + "battery_health_state (bess_id, soh_pct, cycle_count, "
                + "cycles_observed, efc_observed, max_temperature, temp_stress_cycles, freq_events, critical_freq_events, "
                + "responses, avg_response_ms, max_response_ms, missed_responses, anomalies, events_applied, "
                + "last_event_ts, last_event_id, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
        selFr = session.prepare("SELECT * FROM " + ks + "freq_response_1m WHERE bess_id = ? AND day = ? "
                + "AND window_start >= ? AND window_start < ?");
        selEvents = session.prepare("SELECT * FROM " + ks + "bess_event_log WHERE bess_id = ? AND day = ? "
                + "AND event_ts >= ? AND event_ts < ?");
        selEventsByType = session.prepare("SELECT * FROM " + ks + "bess_events_by_type WHERE event_type = ? AND day = ? "
                + "AND event_ts >= ? AND event_ts < ?");
    }

    public static LocalDate day(long tsMs) {
        return LocalDate.ofInstant(Instant.ofEpochMilli(tsMs), ZoneOffset.UTC);
    }

    public static List<LocalDate> days(long fromMs, long untilMs) {
        List<LocalDate> out = new ArrayList<>();
        LocalDate last = day(Math.max(fromMs, untilMs - 1));
        for (LocalDate d = day(fromMs); !d.isAfter(last); d = d.plusDays(1)) {
            out.add(d);
        }
        return out;
    }

    public CompletableFuture<?> writeEvent(BessEvent e) {
        LocalDate d = day(e.eventTs);
        Instant ts = Instant.ofEpochMilli(e.eventTs);
        String payload = Json.write(e.payload);
        BoundStatementBuilder a = insEvent.boundStatementBuilder()
                .setString("bess_id", e.bessId).setLocalDate("day", d).setInstant("event_ts", ts)
                .setString("event_id", e.eventId).setString("event_type", e.eventType).setString("payload", payload);
        BoundStatementBuilder b = insEventByType.boundStatementBuilder()
                .setString("event_type", e.eventType).setLocalDate("day", d).setInstant("event_ts", ts)
                .setString("bess_id", e.bessId).setString("event_id", e.eventId).setString("payload", payload);
        if (e.severity != null) {
            a = a.setString("severity", e.severity);
            b = b.setString("severity", e.severity);
        }
        if (e.rule != null) {
            a = a.setString("rule", e.rule);
            b = b.setString("rule", e.rule);
        }
        if (e.value != null) {
            a = a.setDouble("value", e.value);
            b = b.setDouble("value", e.value);
        }
        return CompletableFuture.allOf(
                session.executeAsync(a.setConsistencyLevel(cl).build()).toCompletableFuture(),
                session.executeAsync(b.setConsistencyLevel(cl).build()).toCompletableFuture());
    }

    public CompletableFuture<?> writeFr(FrAgg w) {
        BoundStatementBuilder s = insFr.boundStatementBuilder()
                .setString("bess_id", w.bessId)
                .setLocalDate("day", day(w.windowStart))
                .setInstant("window_start", Instant.ofEpochMilli(w.windowStart))
                .setInstant("window_end", Instant.ofEpochMilli(w.windowEnd))
                .setInt("samples", (int) w.samples)
                .setInt("fr_samples", (int) w.frSamples)
                .setDouble("min_power_kw", w.minPowerKw)
                .setDouble("max_power_kw", w.maxPowerKw)
                .setDouble("energy_charged_kwh", Json.round(w.energyChargedKwh, 4))
                .setDouble("energy_discharged_kwh", Json.round(w.energyDischargedKwh, 4))
                .setDouble("min_freq", w.minFreq)
                .setDouble("max_freq", w.maxFreq)
                .setInt("freq_events", (int) w.freqEvents)
                .setInt("responses", (int) w.responses)
                .setLong("max_response_ms", w.maxResponseMs)
                .setDouble("soc_end", w.socEnd)
                .setDouble("max_temp", w.maxTemp)
                .setInt("anomalies", (int) w.anomalies);
        if (w.avgPowerKw != null) {
            s = s.setDouble("avg_power_kw", w.avgPowerKw);
        }
        if (w.avgFreq != null) {
            s = s.setDouble("avg_freq", w.avgFreq);
        }
        if (w.energyThroughputKwh != null) {
            s = s.setDouble("energy_throughput_kwh", w.energyThroughputKwh);
        }
        if (w.regulationAccuracyPct != null) {
            s = s.setDouble("regulation_accuracy_pct", w.regulationAccuracyPct);
        }
        if (w.avgResponseMs != null) {
            s = s.setDouble("avg_response_ms", w.avgResponseMs);
        }
        return session.executeAsync(s.setConsistencyLevel(cl).build()).toCompletableFuture();
    }

    public CompletableFuture<?> writeHealth(HealthState h) {
        BoundStatementBuilder s = insHealth.boundStatementBuilder()
                .setString("bess_id", h.bessId)
                .setDouble("soh_pct", h.sohPct)
                .setInt("cycle_count", h.cycleCount)
                .setLong("cycles_observed", h.cyclesObserved)
                .setDouble("efc_observed", h.efcObserved)
                .setDouble("max_temperature", h.maxTemperature)
                .setLong("temp_stress_cycles", h.tempStressCycles)
                .setLong("freq_events", h.freqEvents)
                .setLong("critical_freq_events", h.criticalFreqEvents)
                .setLong("responses", h.responses)
                .setLong("max_response_ms", h.maxResponseMs)
                .setLong("missed_responses", h.missedResponses)
                .setLong("anomalies", h.anomalies)
                .setLong("events_applied", h.eventsApplied)
                .setInstant("last_event_ts", Instant.ofEpochMilli(h.lastEventTs))
                .setInstant("updated_at", Instant.now());
        if (h.avgResponseMs != null) {
            s = s.setDouble("avg_response_ms", h.avgResponseMs);
        }
        if (h.lastEventId != null) {
            s = s.setString("last_event_id", h.lastEventId);
        }
        return session.executeAsync(s.setConsistencyLevel(cl).build()).toCompletableFuture();
    }

    public List<Row> frWindows(String bessId, long fromMs, long untilMs) {
        List<Row> out = new ArrayList<>();
        for (LocalDate d : days(fromMs, untilMs)) {
            for (Row r : session.execute(selFr.bind(bessId, d, Instant.ofEpochMilli(fromMs), Instant.ofEpochMilli(untilMs)))) {
                out.add(r);
            }
        }
        return out;
    }

    public List<Row> events(String bessId, long fromMs, long untilMs) {
        List<Row> out = new ArrayList<>();
        for (LocalDate d : days(fromMs, untilMs)) {
            for (Row r : session.execute(selEvents.bind(bessId, d, Instant.ofEpochMilli(fromMs), Instant.ofEpochMilli(untilMs)))) {
                out.add(r);
            }
        }
        return out;
    }

    public List<Row> eventsByType(String type, long fromMs, long untilMs) {
        List<Row> out = new ArrayList<>();
        for (LocalDate d : days(fromMs, untilMs)) {
            for (Row r : session.execute(selEventsByType.bind(type, d, Instant.ofEpochMilli(fromMs), Instant.ofEpochMilli(untilMs)))) {
                out.add(r);
            }
        }
        return out;
    }

    public List<Row> healthRows() {
        List<Row> out = new ArrayList<>();
        for (Row r : session.execute("SELECT * FROM " + Env.KEYSPACE + ".battery_health_state")) {
            out.add(r);
        }
        return out;
    }

    public static BessEvent eventFromRow(Row r) {
        BessEvent e = new BessEvent();
        e.bessId = r.getString("bess_id");
        e.eventId = r.getString("event_id");
        e.eventType = r.getString("event_type");
        e.eventTs = r.getInstant("event_ts").toEpochMilli();
        e.severity = r.getString("severity");
        e.rule = r.getString("rule");
        e.value = r.isNull("value") ? null : r.getDouble("value");
        String payload = r.getString("payload");
        if (payload != null) {
            e.payload = new LinkedHashMap<>(Json.readMap(payload));
        }
        return e;
    }

    public static Map<String, Object> rowToMap(Row r) {
        Map<String, Object> m = new LinkedHashMap<>();
        int i = 0;
        for (ColumnDefinition cd : r.getColumnDefinitions()) {
            Object v = r.getObject(i++);
            if (v instanceof Instant || v instanceof LocalDate) {
                v = v.toString();
            }
            m.put(cd.getName().asInternal(), v);
        }
        return m;
    }

    @Override
    public void close() {
        session.close();
    }
}
