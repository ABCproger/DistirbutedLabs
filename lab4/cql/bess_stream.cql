CREATE KEYSPACE IF NOT EXISTS bess_stream
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1};

CREATE TABLE IF NOT EXISTS bess_stream.bess_event_log (
    bess_id    text,
    day        date,
    event_ts   timestamp,
    event_id   text,
    event_type text,
    severity   text,
    rule       text,
    value      double,
    payload    text,
    PRIMARY KEY ((bess_id, day), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts ASC, event_id ASC)
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'DAYS', 'compaction_window_size': 1};

CREATE TABLE IF NOT EXISTS bess_stream.battery_health_state (
    bess_id              text PRIMARY KEY,
    soh_pct              double,
    cycle_count          int,
    cycles_observed      bigint,
    efc_observed         double,
    max_temperature      double,
    temp_stress_cycles   bigint,
    freq_events          bigint,
    critical_freq_events bigint,
    responses            bigint,
    avg_response_ms      double,
    max_response_ms      bigint,
    missed_responses     bigint,
    anomalies            bigint,
    events_applied       bigint,
    last_event_ts        timestamp,
    last_event_id        text,
    updated_at           timestamp
) WITH compaction = {'class': 'LeveledCompactionStrategy'};

CREATE TABLE IF NOT EXISTS bess_stream.freq_response_1m (
    bess_id                 text,
    day                     date,
    window_start            timestamp,
    window_end              timestamp,
    samples                 int,
    fr_samples              int,
    avg_power_kw            double,
    min_power_kw            double,
    max_power_kw            double,
    energy_charged_kwh      double,
    energy_discharged_kwh   double,
    energy_throughput_kwh   double,
    avg_freq                double,
    min_freq                double,
    max_freq                double,
    regulation_accuracy_pct double,
    freq_events             int,
    responses               int,
    avg_response_ms         double,
    max_response_ms         bigint,
    soc_end                 double,
    max_temp                double,
    anomalies               int,
    PRIMARY KEY ((bess_id, day), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC)
  AND default_time_to_live = 2592000
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'DAYS', 'compaction_window_size': 1};

CREATE TABLE IF NOT EXISTS bess_stream.bess_events_by_type (
    event_type text,
    day        date,
    event_ts   timestamp,
    bess_id    text,
    event_id   text,
    severity   text,
    rule       text,
    value      double,
    payload    text,
    PRIMARY KEY ((event_type, day), event_ts, bess_id, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, bess_id ASC, event_id ASC)
  AND default_time_to_live = 7776000
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'DAYS', 'compaction_window_size': 1};
