package ua.lab4.bess;

import com.datastax.oss.driver.api.core.cql.Row;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import ua.lab4.bess.model.HealthState;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

public final class ApiServer {
    private final CassandraStore store;
    private final int port;

    public ApiServer(CassandraStore store, int port) {
        this.store = store;
        this.port = port;
    }

    public void start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/", this::handle);
        server.setExecutor(Executors.newFixedThreadPool(4));
        server.start();
        System.out.println("{\"event\":\"api_started\",\"port\":" + port + "}");
    }

    private void handle(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        Map<String, String> q = query(ex.getRequestURI().getRawQuery());
        try {
            Object body;
            switch (path) {
                case "/":
                case "/index.html":
                    sendDashboard(ex);
                    return;
                case "/api/health":
                    body = health();
                    break;
                case "/api/fleet":
                    body = fleet(q);
                    break;
                case "/api/fr":
                    body = fr(q);
                    break;
                case "/api/events":
                    body = events(q);
                    break;
                case "/api/replay":
                    body = replay(q);
                    break;
                default:
                    send(ex, 404, "{\"error\":\"not found\"}");
                    return;
            }
            send(ex, 200, Json.write(body));
        } catch (Exception e) {
            send(ex, 500, "{\"error\":" + Json.write(String.valueOf(e.getMessage())) + "}");
        }
    }

    private static Map<String, String> query(String raw) {
        Map<String, String> m = new HashMap<>();
        if (raw == null || raw.isEmpty()) {
            return m;
        }
        for (String kv : raw.split("&")) {
            int i = kv.indexOf('=');
            if (i > 0) {
                m.put(URLDecoder.decode(kv.substring(0, i), StandardCharsets.UTF_8),
                        URLDecoder.decode(kv.substring(i + 1), StandardCharsets.UTF_8));
            }
        }
        return m;
    }

    private static long until(Map<String, String> q) {
        String u = q.get("until");
        return u == null || u.isEmpty() ? System.currentTimeMillis() : Instant.parse(u).toEpochMilli();
    }

    private static long minutes(Map<String, String> q) {
        return Long.parseLong(q.getOrDefault("minutes", "60"));
    }

    private Object health() {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Row r : store.healthRows()) {
            out.add(CassandraStore.rowToMap(r));
        }
        out.sort(Comparator.comparing(m -> String.valueOf(m.get("bess_id"))));
        return out;
    }

    private Object fr(Map<String, String> q) {
        long until = until(q);
        long from = until - minutes(q) * 60_000L;
        List<Map<String, Object>> out = new ArrayList<>();
        for (Row r : store.frWindows(q.get("bess_id"), from, until)) {
            out.add(CassandraStore.rowToMap(r));
        }
        out.sort(Comparator.comparing(m -> String.valueOf(m.get("window_start"))));
        return out;
    }

    private Object fleet(Map<String, String> q) {
        long until = until(q);
        long from = until - minutes(q) * 60_000L;
        Map<String, Map<String, Object>> health = new HashMap<>();
        for (Row r : store.healthRows()) {
            health.put(r.getString("bess_id"), CassandraStore.rowToMap(r));
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (int i = 0; i < BessSimulator.DEVICES; i++) {
            String id = BessSimulator.id(i);
            long windows = 0, samples = 0, responses = 0, freqEvents = 0, anomalies = 0, maxResp = 0;
            double accSum = 0, respSum = 0, energy = 0;
            long accN = 0;
            String last = null;
            for (Row r : store.frWindows(id, from, until)) {
                windows++;
                samples += r.getInt("samples");
                if (!r.isNull("regulation_accuracy_pct")) {
                    accSum += r.getDouble("regulation_accuracy_pct");
                    accN++;
                }
                int resp = r.getInt("responses");
                responses += resp;
                if (resp > 0 && !r.isNull("avg_response_ms")) {
                    respSum += r.getDouble("avg_response_ms") * resp;
                }
                maxResp = Math.max(maxResp, r.isNull("max_response_ms") ? 0 : r.getLong("max_response_ms"));
                freqEvents += r.getInt("freq_events");
                anomalies += r.getInt("anomalies");
                energy += r.isNull("energy_throughput_kwh") ? 0 : r.getDouble("energy_throughput_kwh");
                String ws = r.getInstant("window_start").toString();
                if (last == null || ws.compareTo(last) > 0) {
                    last = ws;
                }
            }
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("bess_id", id);
            m.put("windows", windows);
            m.put("samples", samples);
            m.put("regulation_accuracy_pct", accN > 0 ? Json.round(accSum / accN, 2) : null);
            m.put("responses", responses);
            m.put("avg_response_ms", responses > 0 ? Json.round(respSum / responses, 0) : null);
            m.put("max_response_ms", maxResp);
            m.put("freq_events", freqEvents);
            m.put("anomalies", anomalies);
            m.put("energy_throughput_mwh", Json.round(energy / 1000.0, 3));
            m.put("last_window", last);
            Map<String, Object> h = health.get(id);
            m.put("soh_pct", h == null ? null : h.get("soh_pct"));
            m.put("cycle_count", h == null ? null : h.get("cycle_count"));
            out.add(m);
        }
        return out;
    }

    private Object events(Map<String, String> q) {
        long until = until(q);
        long from = until - minutes(q) * 60_000L;
        int limit = Integer.parseInt(q.getOrDefault("limit", "200"));
        List<Row> rows;
        if (q.containsKey("bess_id")) {
            rows = store.events(q.get("bess_id"), from, until);
        } else {
            rows = new ArrayList<>();
            String type = q.get("type");
            String[] types = type == null || type.isEmpty()
                    ? new String[]{"FREQUENCY_EVENT", "RESPONSE_EXECUTED", "CYCLE_COMPLETED", "ANOMALY_DETECTED"}
                    : new String[]{type};
            for (String t : types) {
                rows.addAll(store.eventsByType(t, from, until));
            }
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Row r : rows) {
            out.add(CassandraStore.rowToMap(r));
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> String.valueOf(m.get("event_ts"))).reversed());
        return out.size() > limit ? out.subList(0, limit) : out;
    }

    private Object replay(Map<String, String> q) {
        String id = q.get("bess_id");
        long until = until(q);
        long from = until - Long.parseLong(q.getOrDefault("days", "7")) * 86_400_000L;
        HealthState s = new HealthState();
        long t0 = System.nanoTime();
        int n = 0;
        for (Row r : store.events(id, from, until)) {
            s.apply(CassandraStore.eventFromRow(r));
            n++;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("bess_id", id);
        out.put("as_of", Instant.ofEpochMilli(until).toString());
        out.put("events_replayed", n);
        out.put("replay_ms", Json.round((System.nanoTime() - t0) / 1e6, 2));
        out.put("state", s);
        for (Row r : store.healthRows()) {
            if (id != null && id.equals(r.getString("bess_id"))) {
                out.put("stored_current_state", CassandraStore.rowToMap(r));
            }
        }
        return out;
    }

    private void sendDashboard(HttpExchange ex) throws IOException {
        try (InputStream in = ApiServer.class.getResourceAsStream("/dashboard.html")) {
            byte[] bytes = in == null ? "dashboard.html missing".getBytes(StandardCharsets.UTF_8) : in.readAllBytes();
            ex.getResponseHeaders().add("Content-Type", "text/html; charset=utf-8");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        }
    }

    private static void send(HttpExchange ex, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }
}
