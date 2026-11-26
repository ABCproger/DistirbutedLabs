package ua.lab4.bess.model;

import java.util.LinkedHashMap;
import java.util.Map;

public class BessEvent {
    public static final String FREQUENCY_EVENT = "FREQUENCY_EVENT";
    public static final String RESPONSE_EXECUTED = "RESPONSE_EXECUTED";
    public static final String CYCLE_COMPLETED = "CYCLE_COMPLETED";
    public static final String ANOMALY_DETECTED = "ANOMALY_DETECTED";

    public String eventId;
    public String eventType;
    public String bessId;
    public long eventTs;
    public String severity;
    public String rule;
    public Double value;
    public Map<String, Object> payload = new LinkedHashMap<>();

    public static BessEvent of(String bessId, long ts, String type, String severity, String rule, Double value) {
        BessEvent e = new BessEvent();
        e.bessId = bessId;
        e.eventTs = ts;
        e.eventType = type;
        e.severity = severity;
        e.rule = rule;
        e.value = value;
        e.eventId = bessId + "|" + ts + "|" + type + (rule == null ? "" : "|" + rule);
        return e;
    }

    public double num(String key, double def) {
        Object o = payload == null ? null : payload.get(key);
        return o instanceof Number ? ((Number) o).doubleValue() : def;
    }
}
