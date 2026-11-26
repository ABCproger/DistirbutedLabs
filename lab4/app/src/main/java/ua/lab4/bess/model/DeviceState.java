package ua.lab4.bess.model;

import java.util.HashMap;
import java.util.Map;

public class DeviceState {
    public long lastTs = -1;
    public double lastPowerKw;
    public int lastCycleCount = -1;
    public double socMin = 1e9;
    public double socMax = -1e9;
    public double tempMax = -1e9;

    public boolean inEpisode;
    public long episodeStart;
    public boolean responseExpected;
    public boolean responded;
    public boolean timeoutFlagged;

    public long tempN;
    public double tempMean;
    public double tempM2;
    public long voltN;
    public double voltMean;
    public double voltM2;

    public Map<String, Long> lastAnomalyTs = new HashMap<>();
}
