package ua.lab4.bess;

import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import ua.lab4.bess.model.AnnotatedReading;
import ua.lab4.bess.model.BessEvent;
import ua.lab4.bess.model.Device;
import ua.lab4.bess.model.DeviceState;
import ua.lab4.bess.model.Reading;
import ua.lab4.bess.model.Telemetry;

public class FrequencyResponseProcessor implements FixedKeyProcessor<String, Telemetry, AnnotatedReading> {
    public static final String STORE = "fr-device-state";

    static final double NOMINAL_HZ = 50.0;
    static final double DEADBAND_HZ = 0.02;
    static final double FULL_ACTIVATION_HZ = 0.2;
    static final double EPISODE_START_HZ = 0.10;
    static final double EPISODE_END_HZ = 0.05;
    static final double RESPONSE_SHARE = 0.9;
    static final long RESPONSE_TIMEOUT_MS = 10_000;
    static final double GRID_MIN_HZ = 49.8;
    static final double GRID_MAX_HZ = 50.2;
    static final double TEMP_LIMIT_C = 45.0;
    static final double SOC_LOW = 7.0;
    static final double SOC_HIGH = 93.0;
    static final double VOLTAGE_TOLERANCE = 0.10;
    static final double JUMP_SHARE = 0.5;
    static final double Z_THRESHOLD = 3.0;
    static final long Z_MIN_SAMPLES = 120;
    static final long ANOMALY_COOLDOWN_MS = 60_000;

    private FixedKeyProcessorContext<String, AnnotatedReading> ctx;
    private KeyValueStore<String, DeviceState> store;

    @Override
    public void init(FixedKeyProcessorContext<String, AnnotatedReading> context) {
        this.ctx = context;
        this.store = context.getStateStore(STORE);
    }

    static double expectedPower(double devHz, double ratedKw) {
        double mag = Math.abs(devHz);
        if (mag <= DEADBAND_HZ) {
            return 0.0;
        }
        double share = Math.min(1.0, (mag - DEADBAND_HZ) / (FULL_ACTIVATION_HZ - DEADBAND_HZ));
        return -Math.signum(devHz) * share * ratedKw;
    }

    @Override
    public void process(FixedKeyRecord<String, Telemetry> rec) {
        String id = rec.key();
        long ts = rec.timestamp();
        Reading r = rec.value().reading;
        Device d = rec.value().device;
        DeviceState s = store.get(id);
        if (s == null) {
            s = new DeviceState();
        }

        double rated = d.ratedPowerKw;
        double p = r.powerChargeDischarge;
        double f = r.gridFrequency;
        double dev = f - NOMINAL_HZ;
        boolean fr = "frequency_regulation".equals(r.mode);

        AnnotatedReading a = new AnnotatedReading();
        a.bessId = id;
        a.ts = ts;
        a.powerKw = p;
        a.ratedKw = rated;
        a.soc = r.soc;
        a.frequency = f;
        a.temperature = r.temperature;
        a.voltage = r.voltage;
        a.mode = r.mode;
        a.frActive = fr;
        a.expectedKw = expectedPower(dev, rated);
        if (fr) {
            a.regulationError = Math.min(1.0, Math.abs(p - a.expectedKw) / rated);
        }

        if (!s.inEpisode && Math.abs(dev) >= EPISODE_START_HZ) {
            s.inEpisode = true;
            s.episodeStart = ts;
            s.responseExpected = fr;
            s.responded = false;
            s.timeoutFlagged = false;
            a.freqEventStart = true;
            BessEvent e = BessEvent.of(id, ts, BessEvent.FREQUENCY_EVENT,
                    (f < GRID_MIN_HZ || f > GRID_MAX_HZ) ? "critical" : "warning", null, f);
            e.payload.put("deviation_hz", Json.round(dev, 4));
            e.payload.put("mode", r.mode);
            e.payload.put("response_expected", fr);
            e.payload.put("expected_kw", Json.round(a.expectedKw, 1));
            e.payload.put("actual_kw", p);
            a.events.add(e);
        }
        if (s.inEpisode) {
            if (s.responseExpected && !s.responded && fr && a.expectedKw != 0.0
                    && Math.signum(p) == Math.signum(a.expectedKw)
                    && Math.abs(p) >= RESPONSE_SHARE * Math.abs(a.expectedKw)) {
                s.responded = true;
                long ms = ts - s.episodeStart;
                a.responseMs = ms;
                BessEvent e = BessEvent.of(id, ts, BessEvent.RESPONSE_EXECUTED,
                        ms <= RESPONSE_TIMEOUT_MS ? "info" : "warning", null, (double) ms);
                e.payload.put("response_ms", ms);
                e.payload.put("expected_kw", Json.round(a.expectedKw, 1));
                e.payload.put("actual_kw", p);
                e.payload.put("frequency", f);
                e.payload.put("accuracy_pct", Json.round(100.0 * (1.0 - a.regulationError), 2));
                e.payload.put("episode_start", s.episodeStart);
                a.events.add(e);
            }
            if (s.responseExpected && !s.responded && !s.timeoutFlagged && ts - s.episodeStart > RESPONSE_TIMEOUT_MS) {
                s.timeoutFlagged = true;
                BessEvent e = anomaly(id, ts, "RESPONSE_TIMEOUT", "critical", (double) (ts - s.episodeStart));
                e.payload.put("expected_kw", Json.round(a.expectedKw, 1));
                e.payload.put("actual_kw", p);
                e.payload.put("episode_start", s.episodeStart);
                a.events.add(e);
            }
            if (Math.abs(dev) < EPISODE_END_HZ) {
                s.inEpisode = false;
            }
        }

        if (s.lastTs >= 0 && ts - s.lastTs <= 1500 && !s.inEpisode && !a.freqEventStart
                && Math.abs(p - s.lastPowerKw) > JUMP_SHARE * rated && cooldownOk(s, "POWER_JUMP", ts)) {
            BessEvent e = anomaly(id, ts, "POWER_JUMP", "critical", Json.round(p - s.lastPowerKw, 1));
            e.payload.put("previous_kw", s.lastPowerKw);
            e.payload.put("actual_kw", p);
            a.events.add(e);
        }
        if (r.temperature > TEMP_LIMIT_C && cooldownOk(s, "TEMP_HIGH", ts)) {
            a.events.add(anomaly(id, ts, "TEMP_HIGH", "critical", r.temperature));
        }
        if ((r.soc <= SOC_LOW || r.soc >= SOC_HIGH) && cooldownOk(s, "SOC_LIMIT", ts)) {
            a.events.add(anomaly(id, ts, "SOC_LIMIT", "warning", r.soc));
        }
        if (Math.abs(r.voltage / d.nominalVoltage - 1.0) > VOLTAGE_TOLERANCE && cooldownOk(s, "VOLTAGE_RANGE", ts)) {
            BessEvent e = anomaly(id, ts, "VOLTAGE_RANGE", "critical", r.voltage);
            e.payload.put("nominal_v", d.nominalVoltage);
            a.events.add(e);
        }

        double zt = zscore(s.tempN, s.tempMean, s.tempM2, r.temperature);
        if (Math.abs(zt) > Z_THRESHOLD && cooldownOk(s, "ZSCORE_TEMPERATURE", ts)) {
            BessEvent e = anomaly(id, ts, "ZSCORE_TEMPERATURE", "warning", Json.round(zt, 2));
            e.payload.put("temperature", r.temperature);
            e.payload.put("mean", Json.round(s.tempMean, 3));
            a.events.add(e);
        }
        s.tempN++;
        double dt = r.temperature - s.tempMean;
        s.tempMean += dt / s.tempN;
        s.tempM2 += dt * (r.temperature - s.tempMean);

        double zv = zscore(s.voltN, s.voltMean, s.voltM2, r.voltage);
        if (Math.abs(zv) > Z_THRESHOLD && cooldownOk(s, "ZSCORE_VOLTAGE", ts)) {
            BessEvent e = anomaly(id, ts, "ZSCORE_VOLTAGE", "warning", Json.round(zv, 2));
            e.payload.put("voltage", r.voltage);
            e.payload.put("mean", Json.round(s.voltMean, 2));
            a.events.add(e);
        }
        s.voltN++;
        double dv = r.voltage - s.voltMean;
        s.voltMean += dv / s.voltN;
        s.voltM2 += dv * (r.voltage - s.voltMean);

        s.socMin = Math.min(s.socMin, r.soc);
        s.socMax = Math.max(s.socMax, r.soc);
        s.tempMax = Math.max(s.tempMax, r.temperature);
        if (s.lastCycleCount >= 0 && r.cycleCount > s.lastCycleCount) {
            BessEvent e = BessEvent.of(id, ts, BessEvent.CYCLE_COMPLETED, "info", null, (double) r.cycleCount);
            e.payload.put("cycle_count", r.cycleCount);
            e.payload.put("dod_pct", Json.round(s.socMax - s.socMin, 3));
            e.payload.put("max_temp", Json.round(s.tempMax, 2));
            e.payload.put("soc", r.soc);
            a.events.add(e);
            s.socMin = r.soc;
            s.socMax = r.soc;
            s.tempMax = r.temperature;
        }
        int cyclesBefore = s.lastCycleCount >= 0 ? s.lastCycleCount : r.cycleCount;
        for (BessEvent e : a.events) {
            e.payload.put("cycles_before", cyclesBefore);
        }
        s.lastCycleCount = r.cycleCount;
        s.lastTs = ts;
        s.lastPowerKw = p;

        int anomalies = 0;
        for (BessEvent e : a.events) {
            if (BessEvent.ANOMALY_DETECTED.equals(e.eventType)) {
                anomalies++;
            }
        }
        a.anomalies = anomalies;

        store.put(id, s);
        ctx.forward(rec.withValue(a));
    }

    private static BessEvent anomaly(String id, long ts, String rule, String severity, Double value) {
        BessEvent e = BessEvent.of(id, ts, BessEvent.ANOMALY_DETECTED, severity, rule, value);
        e.payload.put("rule", rule);
        return e;
    }

    private static boolean cooldownOk(DeviceState s, String rule, long ts) {
        Long last = s.lastAnomalyTs.get(rule);
        if (last != null && ts - last < ANOMALY_COOLDOWN_MS) {
            return false;
        }
        s.lastAnomalyTs.put(rule, ts);
        return true;
    }

    private static double zscore(long n, double mean, double m2, double x) {
        if (n < Z_MIN_SAMPLES) {
            return 0.0;
        }
        double std = Math.sqrt(m2 / (n - 1));
        return std > 1e-9 ? (x - mean) / std : 0.0;
    }
}
