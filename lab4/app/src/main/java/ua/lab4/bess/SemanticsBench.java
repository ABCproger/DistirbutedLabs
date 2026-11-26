package ua.lab4.bess;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.locks.LockSupport;

public final class SemanticsBench {
    private SemanticsBench() {
    }

    public static void main(String[] argv) {
        Map<String, String> a = Env.args(argv, 0);
        String mode = a.getOrDefault("mode", "eos");
        String in = a.getOrDefault("in", "bench-in");
        String out = a.getOrDefault("out", "bench-out-" + mode);
        String group = a.getOrDefault("group", "bench-" + mode);
        long idleExitMs = Long.parseLong(a.getOrDefault("idle-exit-ms", "5000"));
        long workUs = Long.parseLong(a.getOrDefault("work-us", "0"));

        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        cp.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, group + "-instance");
        cp.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cp.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
        pp.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        switch (mode) {
            case "amo":
                pp.put(ProducerConfig.ACKS_CONFIG, "0");
                pp.put(ProducerConfig.RETRIES_CONFIG, 0);
                pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
                break;
            case "alo":
                pp.put(ProducerConfig.ACKS_CONFIG, "all");
                pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
                break;
            case "eos":
                pp.put(ProducerConfig.ACKS_CONFIG, "all");
                pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
                pp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "bench-tx-" + group);
                break;
            default:
                throw new IllegalArgumentException("mode must be amo|alo|eos");
        }

        long processed = 0;
        long firstNs = 0;
        long lastNs = 0;
        long lastData = System.currentTimeMillis();
        long lastProgress = lastData;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cp);
             KafkaProducer<String, String> producer = new KafkaProducer<>(pp)) {
            if (mode.equals("eos")) {
                producer.initTransactions();
            }
            consumer.subscribe(List.of(in));
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                long now = System.currentTimeMillis();
                if (records.isEmpty()) {
                    if (now - lastData > idleExitMs) {
                        break;
                    }
                    continue;
                }
                lastData = now;
                if (firstNs == 0) {
                    firstNs = System.nanoTime();
                }
                switch (mode) {
                    case "amo":
                        consumer.commitSync();
                        for (ConsumerRecord<String, String> r : records) {
                            work(workUs);
                            producer.send(transform(r, out, mode));
                        }
                        break;
                    case "alo":
                        for (ConsumerRecord<String, String> r : records) {
                            work(workUs);
                            producer.send(transform(r, out, mode));
                        }
                        producer.flush();
                        consumer.commitSync();
                        break;
                    default:
                        producer.beginTransaction();
                        for (ConsumerRecord<String, String> r : records) {
                            work(workUs);
                            producer.send(transform(r, out, mode));
                        }
                        producer.sendOffsetsToTransaction(nextOffsets(records), consumer.groupMetadata());
                        producer.commitTransaction();
                        break;
                }
                processed += records.count();
                lastNs = System.nanoTime();
                if (now - lastProgress >= 5000) {
                    System.out.println(Json.write(Map.of("event", "progress", "mode", mode, "processed", processed)));
                    lastProgress = now;
                }
            }
            producer.flush();
        }
        double secs = firstNs == 0 ? 0 : (lastNs - firstNs) / 1e9;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("summary", "bench");
        m.put("mode", mode);
        m.put("processed", processed);
        m.put("seconds", Json.round(secs, 3));
        m.put("rate", secs > 0 ? Json.round(processed / secs, 1) : 0);
        System.out.println(Json.write(m));
    }

    private static void work(long us) {
        if (us > 0) {
            LockSupport.parkNanos(us * 1000L);
        }
    }

    private static ProducerRecord<String, String> transform(ConsumerRecord<String, String> r, String out, String mode) {
        try {
            ObjectNode n = (ObjectNode) Json.MAPPER.readTree(r.value());
            n.put("processed_by", mode);
            n.put("processed_at", System.currentTimeMillis());
            return new ProducerRecord<>(out, null, r.timestamp(), r.key(), Json.MAPPER.writeValueAsString(n));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Map<TopicPartition, OffsetAndMetadata> nextOffsets(ConsumerRecords<String, String> records) {
        Map<TopicPartition, OffsetAndMetadata> m = new HashMap<>();
        for (TopicPartition tp : records.partitions()) {
            List<ConsumerRecord<String, String>> l = records.records(tp);
            m.put(tp, new OffsetAndMetadata(l.get(l.size() - 1).offset() + 1));
        }
        return m;
    }
}
