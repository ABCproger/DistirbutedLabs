package ua.lab4.bess.model;

import java.util.ArrayList;
import java.util.List;

public class AnnotatedReading {
    public String bessId;
    public long ts;
    public double powerKw;
    public double ratedKw;
    public double soc;
    public double frequency;
    public double temperature;
    public double voltage;
    public String mode;

    public boolean frActive;
    public double expectedKw;
    public double regulationError;
    public boolean freqEventStart;
    public Long responseMs;
    public int anomalies;

    public List<BessEvent> events = new ArrayList<>();
}
