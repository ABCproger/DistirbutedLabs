package ua.lab4.bess;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import ua.lab4.bess.model.Device;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

public final class BessProducer {
    private BessProducer() {
    }

    static KafkaProducer<String, String> producer() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        p.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536);
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(p);
    }

    public static void main(String[] argv) throws Exception {
        String cmd = argv.length > 0 ? argv[0] : "";
        Map<String, String> a = Env.args(argv, 1);
        switch (cmd) {
            case "registry":
                registry(a);
                break;
            case "dataset":
                dataset(a);
                break;
            case "live":
                live(a);
                break;
            case "bench-load":
                benchLoad(a);
                break;
            default:
                System.err.println("usage: BessProducer registry|dataset|live|bench-load [--options]");
                System.exit(2);
        }
    }

    private static void registry(Map<String, String> a) {
        String topic = a.getOrDefault("topic", Env.TOPIC_REGISTRY);
        try (KafkaProducer<String, String> p = producer()) {
            List<Device> devices = BessSimulator.registry();
            for (Device d : devices) {
                p.send(new ProducerRecord<>(topic, d.bessId, Json.write(d)));
            }
            p.flush();
            System.out.println(Json.write(Map.of("summary", "registry", "devices", devices.size(), "topic", topic)));
        }
    }

    private static void dataset(Map<String, String> a) throws InterruptedException {
        String topic = a.getOrDefault("topic", Env.TOPIC_TELEMETRY);
        long t0 = Long.parseLong(a.get("t0"));
        int seconds = Integer.parseInt(a.getOrDefault("seconds", "1200"));
        double rate = Double.parseDouble(a.getOrDefault("rate", "0"));
        long seed = Long.parseLong(a.getOrDefault("seed", "42"));
        boolean tail = !a.containsKey("no-tail");
        BessSimulator sim = new BessSimulator(seed, t0);
        AtomicLong errors = new AtomicLong();
        long sent = 0, valid = 0, invalid = 0;
        long start = System.nanoTime();
        try (KafkaProducer<String, String> p = producer()) {
            for (int k = 0; k < seconds; k++) {
                for (BessSimulator.Rec r : sim.tick()) {
                    p.send(new ProducerRecord<>(topic, null, r.ts, r.key, r.json), (md, ex) -> {
                        if (ex != null) {
                            errors.incrementAndGet();
                        }
                    });
                    sent++;
                    if (r.valid) {
                        valid++;
                    } else {
                        invalid++;
                    }
                }
                pace(start, sent, rate);
                if (k % 300 == 299) {
                    System.out.println(Json.write(Map.of("event", "progress", "sent", sent,
                            "elapsed_s", Json.round((System.nanoTime() - start) / 1e9, 1))));
                }
            }
            long tailRecords = 0;
            if (tail) {
                for (BessSimulator.Rec r : sim.tickAt(t0 + (seconds + 90L) * 1000L)) {
                    p.send(new ProducerRecord<>(topic, null, r.ts, r.key, r.json));
                    tailRecords++;
                }
            }
            p.flush();
            double elapsed = (System.nanoTime() - start) / 1e9;
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("summary", "dataset");
            m.put("topic", topic);
            m.put("t0", t0);
            m.put("seconds", seconds);
            m.put("records", sent + tailRecords);
            m.put("valid", valid);
            m.put("invalid", invalid);
            m.put("tail", tailRecords);
            m.put("send_errors", errors.get());
            m.put("elapsed_s", Json.round(elapsed, 2));
            m.put("rate", Json.round((sent + tailRecords) / Math.max(elapsed, 1e-9), 1));
            System.out.println(Json.write(m));
        }
    }

    private static void live(Map<String, String> a) throws InterruptedException {
        String topic = a.getOrDefault("topic", Env.TOPIC_TELEMETRY);
        long seconds = Long.parseLong(a.getOrDefault("seconds", "0"));
        long seed = Long.parseLong(a.getOrDefault("seed", "7"));
        long t0 = System.currentTimeMillis() / 1000 * 1000;
        BessSimulator sim = new BessSimulator(seed, t0);
        try (KafkaProducer<String, String> p = producer()) {
            for (long k = 0; seconds <= 0 || k < seconds; k++) {
                long wait = t0 + k * 1000 - System.currentTimeMillis();
                if (wait > 0) {
                    Thread.sleep(wait);
                }
                for (BessSimulator.Rec r : sim.tick()) {
                    p.send(new ProducerRecord<>(topic, null, r.ts, r.key, r.json));
                }
                if (k % 60 == 0) {
                    System.out.println(Json.write(Map.of("event", "live", "seconds", k)));
                }
            }
            p.flush();
        }
    }

    private static void benchLoad(Map<String, String> a) {
        String topic = a.getOrDefault("topic", "bench-in");
        long count = Long.parseLong(a.getOrDefault("count", "100000"));
        BessSimulator sim = new BessSimulator(1, System.currentTimeMillis() - count / BessSimulator.DEVICES * 1000L);
        long seq = 0;
        long start = System.nanoTime();
        try (KafkaProducer<String, String> p = producer()) {
            while (seq < count) {
                for (BessSimulator.Rec r : sim.tick()) {
                    if (!r.valid || seq >= count) {
                        continue;
                    }
                    Map<String, Object> m = new LinkedHashMap<>(r.fields);
                    m.put("seq", seq++);
                    p.send(new ProducerRecord<>(topic, null, r.ts, r.key, Json.write(m)));
                }
            }
            p.flush();
        }
        System.out.println(Json.write(Map.of("summary", "bench-load", "topic", topic, "records", seq,
                "elapsed_s", Json.round((System.nanoTime() - start) / 1e9, 2))));
    }

    static void pace(long startNs, long sent, double rate) throws InterruptedException {
        if (rate <= 0) {
            return;
        }
        long targetNs = startNs + (long) (sent * 1e9 / rate);
        long sleepMs = (targetNs - System.nanoTime()) / 1_000_000;
        if (sleepMs > 0) {
            Thread.sleep(sleepMs);
        }
    }
}
