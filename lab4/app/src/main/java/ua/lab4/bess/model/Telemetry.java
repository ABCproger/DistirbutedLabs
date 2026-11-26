package ua.lab4.bess.model;

import ua.lab4.bess.Json;

import java.util.LinkedHashMap;
import java.util.Map;

public class Telemetry {
    public Reading reading;
    public Device device;
    public String error;
    public String raw;

    public static Telemetry parse(String raw) {
        Telemetry t = new Telemetry();
        t.raw = raw;
        if (raw == null) {
            t.error = "null value";
            return t;
        }
        try {
            t.reading = Json.MAPPER.readValue(raw, Reading.class);
        } catch (Exception e) {
            t.error = "unparseable JSON";
        }
        return t;
    }

    public Telemetry withDevice(Device d) {
        this.device = d;
        return this;
    }

    public Telemetry validate() {
        if (error != null) {
            return this;
        }
        Reading r = reading;
        if (r.bessId == null || r.soc == null || r.powerChargeDischarge == null || r.voltage == null
                || r.temperature == null || r.gridFrequency == null || r.cycleCount == null || r.mode == null) {
            error = "missing field";
        } else if (r.soc < 0 || r.soc > 100) {
            error = "soc out of range";
        } else if (r.gridFrequency < 45 || r.gridFrequency > 55) {
            error = "grid_frequency out of range";
        } else if (r.voltage <= 0) {
            error = "voltage out of range";
        } else if (r.temperature < -40 || r.temperature > 120) {
            error = "temperature out of range";
        } else if (device == null) {
            error = "unknown device";
        }
        return this;
    }

    public String toDlqJson(String key) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("key", key);
        m.put("error", error);
        m.put("raw", raw);
        return Json.write(m);
    }
}
