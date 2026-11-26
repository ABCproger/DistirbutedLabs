package ua.lab4.bess;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import ua.lab4.bess.model.AnnotatedReading;
import ua.lab4.bess.model.BessEvent;
import ua.lab4.bess.model.Device;
import ua.lab4.bess.model.DeviceState;
import ua.lab4.bess.model.FrAgg;
import ua.lab4.bess.model.HealthState;
import ua.lab4.bess.model.Telemetry;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public final class StreamsApp {
    static final AtomicLong PROCESSED = new AtomicLong();
    static final long GRACE_S = 5;
    private static final Set<String> THREAD_METRICS = Set.of("commit-latency-avg", "commit-latency-max", "commit-rate",
            "process-rate", "process-latency-avg", "poll-latency-avg", "punctuate-latency-avg");

    private StreamsApp() {
    }

    public static Topology buildTopology() {
        StreamsBuilder b = new StreamsBuilder();
        Serde<String> str = Serdes.String();
        Serde<Device> deviceSerde = Json.serde(Device.class);
        Serde<AnnotatedReading> annotatedSerde = Json.serde(AnnotatedReading.class);
        Serde<FrAgg> aggSerde = Json.serde(FrAgg.class);
        Serde<BessEvent> eventSerde = Json.serde(BessEvent.class);
        Serde<HealthState> healthSerde = Json.serde(HealthState.class);

        GlobalKTable<String, Device> registry = b.globalTable(Env.TOPIC_REGISTRY, Consumed.with(str, deviceSerde),
                Materialized.<String, Device, KeyValueStore<Bytes, byte[]>>as("bess-registry-store")
                        .withKeySerde(str).withValueSerde(deviceSerde));

        b.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(FrequencyResponseProcessor.STORE), str, Json.serde(DeviceState.class)));

        KStream<String, Telemetry> checked = b.stream(Env.TOPIC_TELEMETRY, Consumed.with(str, str))
                .peek((k, v) -> PROCESSED.incrementAndGet())
                .mapValues(Telemetry::parse)
                .leftJoin(registry, (key, t) -> key, Telemetry::withDevice)
                .mapValues(Telemetry::validate);

        checked.filter((k, t) -> t.error != null)
                .mapValues((k, t) -> t.toDlqJson(k))
                .to(Env.TOPIC_DLQ, Produced.with(str, str));

        KStream<String, AnnotatedReading> annotated = checked
                .filter((k, t) -> t.error == null)
                .processValues(FrequencyResponseProcessor::new, FrequencyResponseProcessor.STORE);

        annotated.flatMapValues(a -> a.events)
                .to(Env.TOPIC_EVENTS, Produced.with(str, eventSerde));

        annotated.groupByKey(Grouped.with(str, annotatedSerde))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(GRACE_S)))
                .aggregate(FrAgg::new, (key, a, agg) -> agg.add(a),
                        Materialized.<String, FrAgg, WindowStore<Bytes, byte[]>>as("fr-1m-store")
                                .withKeySerde(str).withValueSerde(aggSerde))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()).withName("fr-1m-final"))
                .toStream()
                .map((wk, agg) -> KeyValue.pair(wk.key(), agg.finish(wk.key(), wk.window().start(), wk.window().end())))
                .to(Env.TOPIC_FR, Produced.with(str, aggSerde));

        b.stream(Env.TOPIC_EVENTS, Consumed.with(str, eventSerde))
                .groupByKey(Grouped.with(str, eventSerde))
                .aggregate(HealthState::new, (key, e, s) -> s.apply(e),
                        Materialized.<String, HealthState, KeyValueStore<Bytes, byte[]>>as("battery-health-store")
                                .withKeySerde(str).withValueSerde(healthSerde))
                .toStream()
                .to(Env.TOPIC_HEALTH, Produced.with(str, healthSerde));

        return b.build();
    }

    static Properties config() {
        Properties p = new Properties();
        String guarantee = Env.str("PROCESSING_GUARANTEE", StreamsConfig.EXACTLY_ONCE_V2);
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, Env.str("APP_ID", "bess-app"));
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, guarantee);
        String commit = Env.str("COMMIT_INTERVAL_MS", "");
        if (!commit.isEmpty()) {
            p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Integer.parseInt(commit));
        }
        p.put(StreamsConfig.STATE_DIR_CONFIG, Env.str("STATE_DIR", "/var/lib/kafka-streams"));
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, Env.integer("NUM_STREAM_THREADS", 1));
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, Env.integer("REPLICATION_FACTOR", 1));
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        p.put(StreamsConfig.mainConsumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), 10_000);
        p.put(StreamsConfig.mainConsumerPrefix(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG), 3_000);
        String instance = Env.str("GROUP_INSTANCE_ID", "");
        if (!instance.isEmpty()) {
            p.put(StreamsConfig.mainConsumerPrefix(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG), instance);
        }
        return p;
    }

    static void waitForTopics(List<String> topics) throws InterruptedException {
        Properties ap = new Properties();
        ap.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
        try (Admin admin = Admin.create(ap)) {
            while (true) {
                try {
                    Set<String> names = admin.listTopics().names().get(10, TimeUnit.SECONDS);
                    if (names.containsAll(topics)) {
                        return;
                    }
                    System.out.println("{\"event\":\"waiting_for_topics\"}");
                } catch (Exception e) {
                    System.out.println("{\"event\":\"waiting_for_kafka\",\"error\":\"" + e.getClass().getSimpleName() + "\"}");
                }
                Thread.sleep(3000);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        waitForTopics(List.of(Env.TOPIC_TELEMETRY, Env.TOPIC_REGISTRY, Env.TOPIC_DLQ, Env.TOPIC_EVENTS,
                Env.TOPIC_FR, Env.TOPIC_HEALTH));
        Topology topology = buildTopology();
        Properties props = config();
        System.out.println("=== TOPOLOGY ===\n" + topology.describe() + "=== END TOPOLOGY ===");
        System.out.println(Json.write(Map.of("event", "config",
                "application_id", props.get(StreamsConfig.APPLICATION_ID_CONFIG),
                "processing_guarantee", props.get(StreamsConfig.PROCESSING_GUARANTEE_CONFIG),
                "commit_interval_ms", String.valueOf(props.getOrDefault(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "default")))));

        KafkaStreams streams = new KafkaStreams(topology, props);
        CountDownLatch done = new CountDownLatch(1);
        streams.setStateListener((newState, oldState) -> {
            System.out.println(Json.write(Map.of("event", "state", "from", oldState.toString(),
                    "to", newState.toString(), "t", System.currentTimeMillis())));
            if (newState == KafkaStreams.State.ERROR || newState == KafkaStreams.State.NOT_RUNNING) {
                done.countDown();
            }
        });
        streams.setUncaughtExceptionHandler(ex -> {
            System.out.println("{\"event\":\"fatal\",\"error\":" + Json.write(String.valueOf(ex)) + "}");
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        streams.setGlobalStateRestoreListener(new RestoreLogger());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> streams.close(Duration.ofSeconds(10))));

        ScheduledExecutorService stats = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "stats");
            t.setDaemon(true);
            return t;
        });
        stats.scheduleAtFixedRate(() -> printStats(streams), 1, 1, TimeUnit.SECONDS);

        streams.start();
        done.await();
        System.exit(streams.state() == KafkaStreams.State.ERROR ? 1 : 0);
    }

    private static void printStats(KafkaStreams streams) {
        try {
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("event", "stats");
            out.put("t", System.currentTimeMillis());
            out.put("state", streams.state().toString());
            out.put("processed", PROCESSED.get());
            for (Map.Entry<MetricName, ? extends Metric> e : streams.metrics().entrySet()) {
                MetricName n = e.getKey();
                if ("stream-thread-metrics".equals(n.group()) && THREAD_METRICS.contains(n.name())) {
                    Object v = e.getValue().metricValue();
                    if (v instanceof Number && Double.isFinite(((Number) v).doubleValue())) {
                        out.put(n.name().replace('-', '_'), Json.round(((Number) v).doubleValue(), 3));
                    }
                }
            }
            System.out.println(Json.write(out));
        } catch (Exception ignored) {
        }
    }

    static final class RestoreLogger implements StateRestoreListener {
        private final Map<String, Long> started = new ConcurrentHashMap<>();

        @Override
        public void onRestoreStart(TopicPartition tp, String storeName, long startingOffset, long endingOffset) {
            started.put(tp + "/" + storeName, System.currentTimeMillis());
        }

        @Override
        public void onBatchRestored(TopicPartition tp, String storeName, long batchEndOffset, long numRestored) {
        }

        @Override
        public void onRestoreEnd(TopicPartition tp, String storeName, long totalRestored) {
            Long t0 = started.remove(tp + "/" + storeName);
            long ms = t0 == null ? -1 : System.currentTimeMillis() - t0;
            System.out.println(Json.write(Map.of("event", "restore", "store", storeName, "partition", tp.toString(),
                    "records", totalRestored, "ms", ms, "t", System.currentTimeMillis())));
        }
    }
}
