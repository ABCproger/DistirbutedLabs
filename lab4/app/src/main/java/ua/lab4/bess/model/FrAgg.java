package ua.lab4.bess.model;

import ua.lab4.bess.Json;

public class FrAgg {
    public static final double SAMPLE_S = 1.0;

    public String bessId;
    public long windowStart;
    public long windowEnd;

    public long samples;
    public long frSamples;
    public double sumPowerKw;
    public double minPowerKw;
    public double maxPowerKw;
    public double energyChargedKwh;
    public double energyDischargedKwh;
    public double sumFreq;
    public double minFreq;
    public double maxFreq;
    public double sumRegError;
    public long freqEvents;
    public long responses;
    public long sumResponseMs;
    public long maxResponseMs;
    public long anomalies;
    public long lastTs = -1;
    public double socEnd;
    public double maxTemp;

    public Double avgPowerKw;
    public Double avgFreq;
    public Double energyThroughputKwh;
    public Double regulationAccuracyPct;
    public Double avgResponseMs;

    public FrAgg add(AnnotatedReading a) {
        if (samples == 0) {
            minPowerKw = maxPowerKw = a.powerKw;
            minFreq = maxFreq = a.frequency;
            maxTemp = a.temperature;
        }
        samples++;
        sumPowerKw += a.powerKw;
        minPowerKw = Math.min(minPowerKw, a.powerKw);
        maxPowerKw = Math.max(maxPowerKw, a.powerKw);
        double kwh = Math.abs(a.powerKw) * SAMPLE_S / 3600.0;
        if (a.powerKw > 0) {
            energyDischargedKwh += kwh;
        } else {
            energyChargedKwh += kwh;
        }
        sumFreq += a.frequency;
        minFreq = Math.min(minFreq, a.frequency);
        maxFreq = Math.max(maxFreq, a.frequency);
        if (a.frActive) {
            frSamples++;
            sumRegError += a.regulationError;
        }
        if (a.freqEventStart) {
            freqEvents++;
        }
        if (a.responseMs != null) {
            responses++;
            sumResponseMs += a.responseMs;
            maxResponseMs = Math.max(maxResponseMs, a.responseMs);
        }
        anomalies += a.anomalies;
        if (a.ts >= lastTs) {
            lastTs = a.ts;
            socEnd = a.soc;
        }
        maxTemp = Math.max(maxTemp, a.temperature);
        return this;
    }

    public FrAgg finish(String bessId, long start, long end) {
        this.bessId = bessId;
        this.windowStart = start;
        this.windowEnd = end;
        if (samples > 0) {
            avgPowerKw = Json.round(sumPowerKw / samples, 3);
            avgFreq = Json.round(sumFreq / samples, 5);
        }
        energyThroughputKwh = Json.round(energyChargedKwh + energyDischargedKwh, 4);
        regulationAccuracyPct = frSamples > 0
                ? Json.round(Math.max(0.0, 100.0 * (1.0 - sumRegError / frSamples)), 4) : null;
        avgResponseMs = responses > 0 ? Json.round((double) sumResponseMs / responses, 1) : null;
        return this;
    }

    public String fingerprint() {
        return samples + "|" + frSamples + "|" + regulationAccuracyPct + "|" + responses + "|" + sumResponseMs
                + "|" + freqEvents + "|" + anomalies + "|" + energyThroughputKwh;
    }
}
