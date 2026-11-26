package ua.lab4.bess.model;

public class HealthState {
    public static final double FADE_PCT_PER_EFC = 20.0 / 6000.0;

    public String bessId;
    public boolean initialized;
    public double sohPct = 100.0;
    public int cycleCount;
    public long cyclesObserved;
    public double efcObserved;
    public double maxTemperature;
    public long tempStressCycles;
    public long freqEvents;
    public long criticalFreqEvents;
    public long responses;
    public long sumResponseMs;
    public long maxResponseMs;
    public Double avgResponseMs;
    public long missedResponses;
    public long anomalies;
    public long eventsApplied;
    public long lastEventTs;
    public String lastEventId;

    public HealthState apply(BessEvent e) {
        if (bessId == null) {
            bessId = e.bessId;
        }
        eventsApplied++;
        if (lastEventId == null || e.eventTs > lastEventTs
                || (e.eventTs == lastEventTs && e.eventId.compareTo(lastEventId) > 0)) {
            lastEventTs = e.eventTs;
            lastEventId = e.eventId;
        }
        if (!initialized && e.payload != null && e.payload.containsKey("cycles_before")) {
            cycleCount = (int) e.num("cycles_before", 0);
            sohPct = 100.0 - FADE_PCT_PER_EFC * cycleCount;
            initialized = true;
        }
        switch (e.eventType) {
            case BessEvent.FREQUENCY_EVENT:
                freqEvents++;
                if ("critical".equals(e.severity)) {
                    criticalFreqEvents++;
                }
                break;
            case BessEvent.RESPONSE_EXECUTED: {
                long ms = (long) e.num("response_ms", 0);
                responses++;
                sumResponseMs += ms;
                maxResponseMs = Math.max(maxResponseMs, ms);
                avgResponseMs = (double) sumResponseMs / responses;
                break;
            }
            case BessEvent.CYCLE_COMPLETED: {
                int cc = (int) e.num("cycle_count", cycleCount);
                double dod = e.num("dod_pct", 0) / 100.0;
                double tmax = e.num("max_temp", 25.0);
                double stress = Math.pow(2.0, Math.max(0.0, (tmax - 25.0) / 10.0));
                sohPct -= FADE_PCT_PER_EFC * dod * stress;
                cycleCount = cc;
                cyclesObserved++;
                efcObserved += dod;
                if (tmax > 40.0) {
                    tempStressCycles++;
                }
                maxTemperature = Math.max(maxTemperature, tmax);
                break;
            }
            case BessEvent.ANOMALY_DETECTED:
                anomalies++;
                if ("RESPONSE_TIMEOUT".equals(e.rule)) {
                    missedResponses++;
                }
                if ("TEMP_HIGH".equals(e.rule) && e.value != null) {
                    maxTemperature = Math.max(maxTemperature, e.value);
                }
                break;
            default:
                break;
        }
        return this;
    }
}
