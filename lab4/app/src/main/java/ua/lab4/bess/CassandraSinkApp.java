package ua.lab4.bess;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import ua.lab4.bess.model.BessEvent;
import ua.lab4.bess.model.FrAgg;
import ua.lab4.bess.model.HealthState;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public final class CassandraSinkApp {
    private CassandraSinkApp() {
    }

    public static void main(String[] args) throws Exception {
        CassandraStore store = CassandraStore.connect();
        new ApiServer(store, Env.integer("API_PORT", 8080)).start();
        List<String> topics = List.of(Env.TOPIC_EVENTS, Env.TOPIC_FR, Env.TOPIC_HEALTH);
        StreamsApp.waitForTopics(topics);

        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, Env.str("SINK_GROUP", "bess-cassandra-sink"));
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        p.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
        p.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3_000);
        p.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, Env.str("SINK_INSTANCE_ID", "bess-sink-1"));
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p);
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                main.join(10_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        long written = 0;
        long batches = 0;
        long lastReport = System.currentTimeMillis();
        try {
            consumer.subscribe(topics);
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (!records.isEmpty()) {
                    written += writeWithRetry(store, records);
                    consumer.commitSync();
                    batches++;
                }
                long now = System.currentTimeMillis();
                if (now - lastReport >= 10_000) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("event", "sink");
                    m.put("t", now);
                    m.put("records_written", written);
                    m.put("batches_committed", batches);
                    System.out.println(Json.write(m));
                    lastReport = now;
                }
            }
        } catch (WakeupException e) {
        } finally {
            consumer.close();
            store.close();
        }
    }

    private static int writeWithRetry(CassandraStore store, ConsumerRecords<String, String> records) throws InterruptedException {
        for (int attempt = 1; ; attempt++) {
            try {
                List<CompletableFuture<?>> futures = new ArrayList<>();
                for (ConsumerRecord<String, String> r : records) {
                    if (r.value() == null) {
                        continue;
                    }
                    if (r.topic().equals(Env.TOPIC_EVENTS)) {
                        futures.add(store.writeEvent(Json.read(r.value(), BessEvent.class)));
                    } else if (r.topic().equals(Env.TOPIC_FR)) {
                        futures.add(store.writeFr(Json.read(r.value(), FrAgg.class)));
                    } else if (r.topic().equals(Env.TOPIC_HEALTH)) {
                        futures.add(store.writeHealth(Json.read(r.value(), HealthState.class)));
                    }
                }
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(60, TimeUnit.SECONDS);
                return futures.size();
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (attempt >= 5) {
                    throw new IllegalStateException("Cassandra write failed 5 times", e);
                }
                System.out.println("{\"event\":\"sink_retry\",\"attempt\":" + attempt + ",\"error\":"
                        + Json.write(String.valueOf(e.getMessage())) + "}");
                Thread.sleep(2000L * attempt);
            }
        }
    }
}
