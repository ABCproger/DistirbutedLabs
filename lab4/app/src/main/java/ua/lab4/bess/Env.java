package ua.lab4.bess;

import java.util.HashMap;
import java.util.Map;

public final class Env {
    private Env() {
    }

    public static String str(String key, String def) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? def : v.trim();
    }

    public static int integer(String key, int def) {
        String v = str(key, null);
        return v == null ? def : Integer.parseInt(v);
    }

    public static final String BOOTSTRAP = str("KAFKA_BOOTSTRAP", "kafka:19092");

    public static final String TOPIC_TELEMETRY = str("TOPIC_TELEMETRY", "bess-telemetry");
    public static final String TOPIC_REGISTRY = str("TOPIC_REGISTRY", "bess-registry");
    public static final String TOPIC_DLQ = str("TOPIC_DLQ", "bess-telemetry-dlq");
    public static final String TOPIC_EVENTS = str("TOPIC_EVENTS", "bess-events");
    public static final String TOPIC_FR = str("TOPIC_FR", "bess-fr-1m");
    public static final String TOPIC_HEALTH = str("TOPIC_HEALTH", "bess-health-state");

    public static final String CASSANDRA_CONTACT_POINTS = str("CASSANDRA_CONTACT_POINTS", "cassandra:9042");
    public static final String CASSANDRA_DC = str("CASSANDRA_DC", "dc1");
    public static final String KEYSPACE = str("CASSANDRA_KEYSPACE", "bess_stream");

    public static final String RESULTS_DIR = str("RESULTS_DIR", "/lab/results");

    public static Map<String, String> args(String[] argv, int from) {
        Map<String, String> out = new HashMap<>();
        for (int i = from; i < argv.length; i++) {
            String a = argv[i];
            if (!a.startsWith("--")) {
                continue;
            }
            String key = a.substring(2);
            if (i + 1 < argv.length && !argv[i + 1].startsWith("--")) {
                out.put(key, argv[++i]);
            } else {
                out.put(key, "true");
            }
        }
        return out;
    }
}
