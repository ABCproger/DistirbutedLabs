package ua.lab4.bess;

import ua.lab4.bess.model.Device;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

public final class BessSimulator {
    public static final int DEVICES = 25;
    private static final double[] RATED_MW = {1, 2, 2, 3, 5, 5, 5, 8, 10, 10, 10, 12, 15, 15, 20, 20, 20, 25, 30, 30,
            40, 40, 50, 50, 50};
    private static final String[] SITES = {"Kyiv", "Lviv", "Odesa", "Dnipro", "Kharkiv", "Zaporizhzhia", "Vinnytsia",
            "Rivne", "Poltava", "Cherkasy", "Zhytomyr", "Sumy", "Chernihiv"};
    public static final double INVALID_SHARE = 0.002;

    public static final class Rec {
        public final String key;
        public final long ts;
        public final boolean valid;
        public final Map<String, Object> fields;
        public final String json;

        Rec(String key, long ts, boolean valid, Map<String, Object> fields, String json) {
            this.key = key;
            this.ts = ts;
            this.valid = valid;
            this.fields = fields;
            this.json = json;
        }
    }

    public static String id(int i) {
        return String.format("BESS_%03d", i + 1);
    }

    static String modeOf(int i) {
        switch (i + 1) {
            case 5: case 10: case 15: case 20: case 23:
                return "arbitrage";
            case 3: case 12: case 18:
                return "peak_shaving";
            case 25:
                return "backup";
            default:
                return "frequency_regulation";
        }
    }

    public static List<Device> registry() {
        List<Device> out = new ArrayList<>();
        for (int i = 0; i < DEVICES; i++) {
            Device d = new Device();
            d.bessId = id(i);
            d.site = SITES[i % SITES.length];
            d.ratedPowerKw = RATED_MW[i] * 1000.0;
            d.capacityKwh = d.ratedPowerKw * (i % 3 == 0 ? 2.0 : 1.0);
            d.nominalVoltage = RATED_MW[i] <= 5 ? 800.0 : RATED_MW[i] <= 20 ? 1000.0 : 1500.0;
            d.chemistry = i % 4 == 3 ? "NMC" : "LFP";
            d.defaultMode = modeOf(i);
            out.add(d);
        }
        return out;
    }

    private final Random rnd;
    private final long t0;
    private final List<Device> devices = registry();
    private long k;
    private long seq;
    private double ou;
    private long nextEventAt;
    private long evStart = -1;
    private double evDepth;
    private long evDuration;
    private final double[] soc = new double[DEVICES];
    private final double[] power = new double[DEVICES];
    private final double[] temp = new double[DEVICES];
    private final double[] ambient = new double[DEVICES];
    private final int[] cycles = new int[DEVICES];
    private final double[] soh0 = new double[DEVICES];
    private final double[][] targetHist = new double[DEVICES][32];
    private final int[] phase = new int[DEVICES];
    private final long[] phaseStart = new long[DEVICES];

    public BessSimulator(long seed, long t0Ms) {
        this.rnd = new Random(seed);
        this.t0 = t0Ms;
        this.nextEventAt = 60 + rnd.nextInt(60);
        for (int i = 0; i < DEVICES; i++) {
            String mode = modeOf(i);
            soc[i] = mode.equals("frequency_regulation") ? 50.0 : 30.0 + rnd.nextDouble() * 40.0;
            ambient[i] = 21.0 + rnd.nextDouble() * 4.0;
            boolean cycling = mode.equals("arbitrage") || mode.equals("peak_shaving");
            temp[i] = ambient[i] + (cycling ? 4.0 : 0.3);
            cycles[i] = 200 + i * 97;
            soh0[i] = 100.0 - HealthStateFade.PCT_PER_CYCLE * cycles[i];
            phase[i] = rnd.nextInt(2);
            phaseStart[i] = -rnd.nextInt(120);
        }
    }

    private static final class HealthStateFade {
        static final double PCT_PER_CYCLE = 20.0 / 6000.0;
    }

    public long elapsedSeconds() {
        return k;
    }

    public List<Rec> tick() {
        return step(t0 + k * 1000L, false);
    }

    public List<Rec> tickAt(long tsMs) {
        return step(tsMs, true);
    }

    private double gridDeviation() {
        if (evStart < 0 && k >= nextEventAt) {
            evStart = k;
            double sign = rnd.nextDouble() < 0.2 ? 1.0 : -1.0;
            evDepth = sign * (0.11 + rnd.nextDouble() * 0.15);
            evDuration = 20 + rnd.nextInt(41);
        }
        ou += -0.1 * ou + rnd.nextGaussian() * 0.006;
        double ev = 0.0;
        if (evStart >= 0) {
            long t = k - evStart;
            if (t < 2) {
                ev = evDepth * (t + 1) / 2.0;
            } else if (t < evDuration) {
                ev = evDepth;
            } else if (t < evDuration + 15) {
                ev = evDepth * (1.0 - (t - evDuration) / 15.0);
            } else {
                evStart = -1;
                nextEventAt = k + 120 + rnd.nextInt(151);
            }
        }
        return ou + ev;
    }

    private List<Rec> step(long ts, boolean forceValid) {
        double f = Math.max(49.5, Math.min(50.5, 50.0 + gridDeviation()));
        double fr = Json.round(f, 3);
        long cyc = k % 1800;
        String iso = Instant.ofEpochMilli(ts).toString();
        List<Rec> out = new ArrayList<>(DEVICES);
        for (int i = 0; i < DEVICES; i++) {
            Device d = devices.get(i);
            int n = i + 1;
            double rated = d.ratedPowerKw;
            String mode = d.defaultMode;
            double p = power[i];
            double noise = rnd.nextGaussian();
            if (mode.equals("frequency_regulation")) {
                double gain = n == 21 ? 0.7 : 1.0;
                int dead = n == 13 ? 4 : 1 + (n % 3);
                double tau = n == 13 ? 9.0 : 0.8 + (n % 4) * 0.5;
                double socBias = (soc[i] - 50.0) / 50.0 * 0.05 * rated;
                double target = FrequencyResponseProcessor.expectedPower(fr - 50.0, rated) * gain + socBias;
                double[] h = targetHist[i];
                h[(int) (k % h.length)] = target;
                double delayed = k >= dead ? h[(int) ((k - dead) % h.length)] : 0.0;
                p += (delayed - p) * (1.0 - Math.exp(-1.0 / tau)) + noise * 0.003 * rated;
            } else if (mode.equals("arbitrage") || mode.equals("peak_shaving")) {
                boolean arb = mode.equals("arbitrage");
                long period = phase[i] == 1 ? (arb ? 120 + n * 3 : 180) : (arb ? 120 + n * 3 : 270);
                boolean switchNow = k - phaseStart[i] >= period
                        || (phase[i] == 0 && soc[i] >= 92.0) || (phase[i] == 1 && soc[i] <= 8.0);
                if (switchNow) {
                    if (phase[i] == 1) {
                        cycles[i]++;
                    }
                    phase[i] = 1 - phase[i];
                    phaseStart[i] = k;
                }
                double target = phase[i] == 1 ? (arb ? 0.8 : 0.6) * rated : (arb ? -0.8 : -0.4) * rated;
                p += (target - p) * (1.0 - Math.exp(-1.0 / 3.0)) + noise * 0.003 * rated;
            } else {
                p = 0.0;
            }
            if (n == 5 && cyc >= 450 && cyc < 510) {
                p = 0.0;
            }
            if ((soc[i] <= 5.0 && p > 0) || (soc[i] >= 95.0 && p < 0)) {
                p = 0.0;
            }
            power[i] = p;
            double cap = d.capacityKwh;
            if (p > 0) {
                soc[i] -= p / 3600.0 / cap * 100.0 / 0.95;
            } else {
                soc[i] += -p / 3600.0 / cap * 100.0 * 0.95;
            }
            soc[i] = Math.max(5.0, Math.min(95.0, soc[i]));

            temp[i] += (ambient[i] + 6.0 * Math.abs(p) / rated - temp[i]) / 600.0 + rnd.nextGaussian() * 0.05;
            if (n == 17 && cyc >= 700 && cyc < 760) {
                temp[i] += 0.4;
            }
            double v = d.nominalVoltage * (1.0 - 0.02 * p / rated + rnd.nextGaussian() * 0.003);
            if (n == 9 && cyc >= 480 && cyc < 490) {
                v *= 0.85;
            }
            double pr = Json.round(p, 1);
            double vr = Json.round(v, 1);

            Map<String, Object> m = new LinkedHashMap<>();
            m.put("seq", seq++);
            m.put("bess_id", d.bessId);
            m.put("timestamp", iso);
            m.put("soc", Json.round(soc[i], 2));
            m.put("power_charge_discharge", pr);
            m.put("voltage", vr);
            m.put("current", Json.round(pr * 1000.0 / vr, 1));
            m.put("temperature", Json.round(temp[i], 2));
            m.put("available_capacity", Json.round(cap * soh0[i] / 100.0 * soc[i] / 100.0, 1));
            m.put("cycle_count", cycles[i]);
            m.put("grid_frequency", fr);
            m.put("mode", mode);
            m.put("status", pr > 0.005 * rated ? "discharging" : pr < -0.005 * rated ? "charging" : "idle");

            double u = rnd.nextDouble();
            int kind = rnd.nextInt(3);
            if (!forceValid && u < INVALID_SHARE) {
                String json;
                if (kind == 0) {
                    json = "{\"bess_id\":\"" + d.bessId + "\",\"soc\":";
                } else if (kind == 1) {
                    m.remove("grid_frequency");
                    json = Json.write(m);
                } else {
                    m.put("soc", 140.0);
                    json = Json.write(m);
                }
                out.add(new Rec(d.bessId, ts, false, null, json));
            } else {
                out.add(new Rec(d.bessId, ts, true, m, Json.write(m)));
            }
        }
        k++;
        return out;
    }
}
