package ua.lab4.bess;

import com.datastax.oss.driver.api.core.cql.Row;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import ua.lab4.bess.model.BessEvent;
import ua.lab4.bess.model.FrAgg;
import ua.lab4.bess.model.HealthState;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;

public final class Verifier {
    private Verifier() {
    }

    public static void main(String[] argv) throws Exception {
        String cmd = argv.length > 0 ? argv[0] : "";
        Map<String, String> a = Env.args(argv, 1);
        switch (cmd) {
            case "stream":
                stream(a);
                break;
            case "bench":
                bench(a);
                break;
            case "replay":
                replay(a);
                break;
            case "summary":
                summary(a);
                break;
            default:
                System.err.println("usage: Verifier stream|bench|replay|summary [--options]");
                System.exit(2);
        }
        System.exit(0);
    }

    static long readAll(String topic, String isolation, Consumer<ConsumerRecord<String, String>> fn) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5000);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        long n = 0;
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            List<TopicPartition> parts = new ArrayList<>();
            for (PartitionInfo pi : c.partitionsFor(topic)) {
                parts.add(new TopicPartition(topic, pi.partition()));
            }
            c.assign(parts);
            c.seekToBeginning(parts);
            Map<TopicPartition, Long> end = c.endOffsets(parts);
            long deadline = System.currentTimeMillis() + 180_000;
            while (System.currentTimeMillis() < deadline) {
                boolean done = true;
                for (TopicPartition tp : parts) {
                    if (c.position(tp) < end.get(tp)) {
                        done = false;
                        break;
                    }
                }
                if (done) {
                    break;
                }
                for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(500))) {
                    fn.accept(r);
                    n++;
                }
            }
        }
        return n;
    }

    private static void writeFile(String name, String content) throws IOException {
        Path dir = Path.of(Env.RESULTS_DIR, "raw");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve(name), content, StandardCharsets.UTF_8);
    }

    private static void stream(Map<String, String> a) throws Exception {
        String tag = a.getOrDefault("tag", "run");
        long t0 = Long.parseLong(a.get("t0"));
        int seconds = Integer.parseInt(a.get("seconds"));
        long seed = Long.parseLong(a.getOrDefault("seed", "42"));
        long tEnd = t0 + seconds * 1000L;

        Map<String, Integer> expected = new TreeMap<>();
        BessSimulator sim = new BessSimulator(seed, t0);
        for (int k = 0; k < seconds; k++) {
            for (BessSimulator.Rec r : sim.tick()) {
                if (r.valid) {
                    expected.merge(r.key + "|" + (r.ts - r.ts % 60_000), 1, Integer::sum);
                }
            }
        }
        long samplesExpected = expected.values().stream().mapToLong(Integer::longValue).sum();

        Map<String, FrAgg> lastWindow = new HashMap<>();
        Map<String, Integer> windowSeen = new HashMap<>();
        long frRc = readAll(Env.TOPIC_FR, "read_committed", r -> {
            FrAgg w = Json.read(r.value(), FrAgg.class);
            String key = w.bessId + "|" + w.windowStart;
            lastWindow.put(key, w);
            windowSeen.merge(key, 1, Integer::sum);
        });
        long frRu = readAll(Env.TOPIC_FR, "read_uncommitted", r -> { });

        Map<String, Integer> eventSeen = new HashMap<>();
        Map<String, Long> typeDistinct = new TreeMap<>();
        long evRc = readAll(Env.TOPIC_EVENTS, "read_committed", r -> {
            BessEvent e = Json.read(r.value(), BessEvent.class);
            if (eventSeen.merge(e.eventId, 1, Integer::sum) == 1) {
                typeDistinct.merge(e.eventType, 1L, Long::sum);
            }
        });
        long evRu = readAll(Env.TOPIC_EVENTS, "read_uncommitted", r -> { });
        long dlq = readAll(Env.TOPIC_DLQ, "read_committed", r -> { });

        long samplesObserved = 0;
        int windowsMissing = 0;
        int windowsWrongCount = 0;
        for (Map.Entry<String, Integer> e : expected.entrySet()) {
            FrAgg w = lastWindow.get(e.getKey());
            if (w == null) {
                windowsMissing++;
            } else {
                samplesObserved += w.samples;
                if (w.samples != e.getValue()) {
                    windowsWrongCount++;
                }
            }
        }
        int windowsUnexpected = 0;
        for (String k : lastWindow.keySet()) {
            if (!expected.containsKey(k)) {
                windowsUnexpected++;
            }
        }
        long frDuplicates = frRc - lastWindow.size();
        long evDuplicates = evRc - eventSeen.size();

        TreeMap<String, String> fp = new TreeMap<>();
        for (Map.Entry<String, FrAgg> e : lastWindow.entrySet()) {
            fp.put(e.getKey(), e.getValue().fingerprint());
        }
        TreeSet<String> eventIds = new TreeSet<>(eventSeen.keySet());
        writeFile("windows_" + tag + ".json", Json.write(fp));
        writeFile("events_" + tag + ".json", Json.write(eventIds));

        Map<String, Object> res = new LinkedHashMap<>();
        res.put("summary", "stream");
        res.put("tag", tag);
        res.put("windows_expected", expected.size());
        res.put("fr_records_read_committed", frRc);
        res.put("fr_records_read_uncommitted", frRu);
        res.put("fr_distinct_windows", lastWindow.size());
        res.put("fr_duplicate_records", frDuplicates);
        res.put("windows_missing", windowsMissing);
        res.put("windows_unexpected", windowsUnexpected);
        res.put("windows_wrong_count", windowsWrongCount);
        res.put("samples_expected", samplesExpected);
        res.put("samples_observed", samplesObserved);
        res.put("samples_diff", samplesObserved - samplesExpected);
        res.put("events_read_committed", evRc);
        res.put("events_read_uncommitted", evRu);
        res.put("events_distinct", eventSeen.size());
        res.put("events_duplicate_records", evDuplicates);
        res.put("events_by_type", typeDistinct);
        res.put("dlq_records", dlq);

        String ref = a.get("reference");
        if (ref != null) {
            Path dir = Path.of(Env.RESULTS_DIR, "raw");
            @SuppressWarnings("unchecked")
            Map<String, Object> refFp = Json.read(Files.readString(dir.resolve("windows_" + ref + ".json")), Map.class);
            @SuppressWarnings("unchecked")
            List<Object> refEvents = Json.read(Files.readString(dir.resolve("events_" + ref + ".json")), List.class);
            int differ = 0;
            for (Map.Entry<String, Object> e : refFp.entrySet()) {
                if (!String.valueOf(e.getValue()).equals(fp.get(e.getKey()))) {
                    differ++;
                }
            }
            Set<String> refSet = new HashSet<>();
            for (Object o : refEvents) {
                refSet.add(String.valueOf(o));
            }
            int missing = 0;
            for (String id : refSet) {
                if (!eventIds.contains(id)) {
                    missing++;
                }
            }
            int extra = 0;
            for (String id : eventIds) {
                if (!refSet.contains(id)) {
                    extra++;
                }
            }
            res.put("reference", ref);
            res.put("windows_differ_from_reference", differ);
            res.put("events_missing_vs_reference", missing);
            res.put("events_extra_vs_reference", extra);
        }

        if (a.containsKey("cassandra")) {
            try (CassandraStore store = CassandraStore.connect()) {
                long rows = 0, sumSamples = 0, evRows = 0, eventsApplied = 0;
                int wrong = 0;
                for (int i = 0; i < BessSimulator.DEVICES; i++) {
                    String id = BessSimulator.id(i);
                    for (Row r : store.frWindows(id, t0, tEnd)) {
                        rows++;
                        int s = r.getInt("samples");
                        sumSamples += s;
                        Integer exp = expected.get(id + "|" + r.getInstant("window_start").toEpochMilli());
                        if (exp == null || exp != s) {
                            wrong++;
                        }
                    }
                    evRows += store.events(id, t0, tEnd + 300_000L).size();
                }
                for (Row r : store.healthRows()) {
                    eventsApplied += r.getLong("events_applied");
                }
                res.put("cassandra_fr_rows", rows);
                res.put("cassandra_samples", sumSamples);
                res.put("cassandra_windows_wrong_count", wrong);
                res.put("cassandra_event_rows", evRows);
                res.put("cassandra_health_events_applied", eventsApplied);
            }
        }
        System.out.println(Json.write(res));
    }

    private static void bench(Map<String, String> a) {
        String topic = a.get("topic");
        int count = Integer.parseInt(a.get("count"));
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("summary", "bench_verify");
        res.put("topic", topic);
        res.put("input_records", count);
        for (String iso : new String[]{"read_committed", "read_uncommitted"}) {
            BitSet seen = new BitSet(count);
            long[] dup = {0};
            long total = readAll(topic, iso, r -> {
                try {
                    JsonNode n = Json.MAPPER.readTree(r.value());
                    int seq = n.get("seq").asInt();
                    if (seen.get(seq)) {
                        dup[0]++;
                    } else {
                        seen.set(seq);
                    }
                } catch (IOException e) {
                    dup[0] += 0;
                }
            });
            String p = iso.equals("read_committed") ? "rc_" : "ru_";
            res.put(p + "output_records", total);
            res.put(p + "distinct", seen.cardinality());
            res.put(p + "missing", count - seen.cardinality());
            res.put(p + "duplicates", dup[0]);
        }
        System.out.println(Json.write(res));
    }

    private static void replay(Map<String, String> a) throws Exception {
        long t0 = Long.parseLong(a.get("t0"));
        int seconds = Integer.parseInt(a.get("seconds"));
        long tEnd = t0 + seconds * 1000L;
        long until = tEnd + 300_000L;

        Map<String, HealthState> fromKafka = new TreeMap<>();
        long kStart = System.nanoTime();
        long kafkaEvents = readAll(Env.TOPIC_EVENTS, "read_committed", r -> {
            BessEvent e = Json.read(r.value(), BessEvent.class);
            fromKafka.computeIfAbsent(e.bessId, k -> new HealthState()).apply(e);
        });
        double kafkaMs = (System.nanoTime() - kStart) / 1e6;

        List<Map<String, Object>> devices = new ArrayList<>();
        int matchKafka = 0, matchCass = 0, perfMatch = 0;
        long cassEvents = 0;
        double cassMs = 0;
        Map<String, Object> asOf = new LinkedHashMap<>();
        try (CassandraStore store = CassandraStore.connect()) {
            Map<String, Row> stored = new HashMap<>();
            for (Row r : store.healthRows()) {
                stored.put(r.getString("bess_id"), r);
            }
            for (int i = 0; i < BessSimulator.DEVICES; i++) {
                String id = BessSimulator.id(i);
                long cStart = System.nanoTime();
                HealthState c = new HealthState();
                long responseEvents = 0;
                List<Row> rows = store.events(id, t0, until);
                for (Row r : rows) {
                    BessEvent e = CassandraStore.eventFromRow(r);
                    c.apply(e);
                    if (BessEvent.RESPONSE_EXECUTED.equals(e.eventType) && e.eventTs < tEnd) {
                        responseEvents++;
                    }
                }
                cassMs += (System.nanoTime() - cStart) / 1e6;
                cassEvents += rows.size();
                long responsesInWindows = 0;
                for (Row r : store.frWindows(id, t0, tEnd)) {
                    responsesInWindows += r.getInt("responses");
                }
                HealthState k = fromKafka.getOrDefault(id, new HealthState());
                Row s = stored.get(id);
                boolean mk = s != null && same(k, s);
                boolean mc = s != null && same(c, s);
                matchKafka += mk ? 1 : 0;
                matchCass += mc ? 1 : 0;
                perfMatch += responseEvents == responsesInWindows ? 1 : 0;
                Map<String, Object> d = new LinkedHashMap<>();
                d.put("bess_id", id);
                d.put("events_kafka", k.eventsApplied);
                d.put("events_cassandra", c.eventsApplied);
                d.put("events_stored", s == null ? null : s.getLong("events_applied"));
                d.put("soh_kafka_replay", Json.round(k.sohPct, 6));
                d.put("soh_cassandra_replay", Json.round(c.sohPct, 6));
                d.put("soh_stored", s == null ? null : Json.round(s.getDouble("soh_pct"), 6));
                d.put("responses_events", responseEvents);
                d.put("responses_in_windows", responsesInWindows);
                d.put("match_kafka_vs_stored", mk);
                d.put("match_cassandra_vs_stored", mc);
                devices.add(d);
                if (id.equals("BESS_013")) {
                    long mid = t0 + seconds * 500L;
                    HealthState m = new HealthState();
                    for (Row r : store.events(id, t0, mid)) {
                        m.apply(CassandraStore.eventFromRow(r));
                    }
                    asOf.put("bess_id", id);
                    asOf.put("as_of_ms", mid);
                    asOf.put("state", m);
                }
            }
        }
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("summary", "replay");
        res.put("kafka_events_replayed", kafkaEvents);
        res.put("kafka_replay_ms", Json.round(kafkaMs, 1));
        res.put("cassandra_events_replayed", cassEvents);
        res.put("cassandra_replay_ms", Json.round(cassMs, 1));
        res.put("devices_match_kafka_vs_stored", matchKafka);
        res.put("devices_match_cassandra_vs_stored", matchCass);
        res.put("devices_responses_consistent", perfMatch);
        res.put("devices", devices);
        res.put("as_of_example", asOf);
        System.out.println(Json.write(res));
    }

    private static boolean same(HealthState h, Row r) {
        return Math.abs(h.sohPct - r.getDouble("soh_pct")) < 1e-9
                && h.eventsApplied == r.getLong("events_applied")
                && h.responses == r.getLong("responses")
                && h.freqEvents == r.getLong("freq_events")
                && h.cyclesObserved == r.getLong("cycles_observed")
                && h.anomalies == r.getLong("anomalies")
                && h.missedResponses == r.getLong("missed_responses");
    }

    private static void summary(Map<String, String> a) throws Exception {
        long t0 = Long.parseLong(a.get("t0"));
        int seconds = Integer.parseInt(a.get("seconds"));
        long tEnd = t0 + seconds * 1000L;
        List<Map<String, Object>> out = new ArrayList<>();
        try (CassandraStore store = CassandraStore.connect()) {
            Map<String, Row> health = new HashMap<>();
            for (Row r : store.healthRows()) {
                health.put(r.getString("bess_id"), r);
            }
            Map<String, String> modes = new HashMap<>();
            Map<String, Double> rated = new HashMap<>();
            BessSimulator.registry().forEach(d -> {
                modes.put(d.bessId, d.defaultMode);
                rated.put(d.bessId, d.ratedPowerKw / 1000.0);
            });
            for (int i = 0; i < BessSimulator.DEVICES; i++) {
                String id = BessSimulator.id(i);
                long windows = 0, samples = 0, responses = 0, freqEvents = 0, anomalies = 0, maxResp = 0;
                double accSum = 0, respSum = 0, energy = 0;
                long accN = 0;
                for (Row r : store.frWindows(id, t0, tEnd)) {
                    windows++;
                    samples += r.getInt("samples");
                    if (!r.isNull("regulation_accuracy_pct")) {
                        accSum += r.getDouble("regulation_accuracy_pct");
                        accN++;
                    }
                    int resp = r.getInt("responses");
                    responses += resp;
                    if (resp > 0 && !r.isNull("avg_response_ms")) {
                        respSum += r.getDouble("avg_response_ms") * resp;
                    }
                    maxResp = Math.max(maxResp, r.getLong("max_response_ms"));
                    freqEvents += r.getInt("freq_events");
                    anomalies += r.getInt("anomalies");
                    energy += r.isNull("energy_throughput_kwh") ? 0 : r.getDouble("energy_throughput_kwh");
                }
                Row h = health.get(id);
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("bess_id", id);
                m.put("mode", modes.get(id));
                m.put("rated_mw", rated.get(id));
                m.put("windows", windows);
                m.put("samples", samples);
                m.put("regulation_accuracy_pct", accN > 0 ? Json.round(accSum / accN, 2) : "");
                m.put("freq_events", freqEvents);
                m.put("responses", responses);
                m.put("avg_response_ms", responses > 0 ? Json.round(respSum / responses, 0) : "");
                m.put("max_response_ms", maxResp);
                m.put("missed_responses", h == null ? "" : h.getLong("missed_responses"));
                m.put("anomalies", anomalies);
                m.put("energy_throughput_mwh", Json.round(energy / 1000.0, 3));
                m.put("cycles_observed", h == null ? "" : h.getLong("cycles_observed"));
                m.put("soh_pct", h == null ? "" : Json.round(h.getDouble("soh_pct"), 4));
                out.add(m);
            }
        }
        System.out.println(Json.write(Map.of("summary", "kpi", "devices", out)));
    }
}
