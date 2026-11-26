package ua.lab4.bess;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

public final class LatencyProbe {
    private LatencyProbe() {
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> a = Env.args(argv, 0);
        String in = a.getOrDefault("in", "bench-in");
        String out = a.get("out");
        double rate = Double.parseDouble(a.getOrDefault("rate", "1000"));
        int seconds = Integer.parseInt(a.getOrDefault("seconds", "20"));
        int warmup = Integer.parseInt(a.getOrDefault("warmup", "3"));
        String runId = UUID.randomUUID().toString().substring(0, 8);
        long total = (long) (rate * seconds);
        long warmCount = (long) (rate * warmup);

        List<Long> latencies = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean stop = new AtomicBoolean();
        CountDownLatch ready = new CountDownLatch(1);
        Thread reader = new Thread(() -> {
            Properties cp = new Properties();
            cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
            cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            try (KafkaConsumer<String, String> c = new KafkaConsumer<>(cp)) {
                List<TopicPartition> parts = new ArrayList<>();
                for (PartitionInfo pi : c.partitionsFor(out)) {
                    parts.add(new TopicPartition(out, pi.partition()));
                }
                c.assign(parts);
                c.seekToEnd(parts);
                for (TopicPartition tp : parts) {
                    c.position(tp);
                }
                ready.countDown();
                String marker = "\"probe\":\"" + runId + "\"";
                while (!stop.get()) {
                    for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(20))) {
                        if (r.value() != null && r.value().contains(marker) && !r.value().contains("\"warm\":true")) {
                            latencies.add(System.currentTimeMillis() - r.timestamp());
                        }
                    }
                }
            }
        }, "probe-reader");
        reader.start();
        ready.await();

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.BOOTSTRAP);
        pp.put(ProducerConfig.ACKS_CONFIG, "all");
        pp.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        BessSimulator sim = new BessSimulator(3, System.currentTimeMillis());
        long sent = 0;
        long start = System.nanoTime();
        try (KafkaProducer<String, String> p = new KafkaProducer<>(pp)) {
            outer:
            while (true) {
                for (BessSimulator.Rec r : sim.tick()) {
                    if (sent >= total) {
                        break outer;
                    }
                    if (!r.valid) {
                        continue;
                    }
                    Map<String, Object> m = new LinkedHashMap<>(r.fields);
                    m.put("seq", sent);
                    m.put("probe", runId);
                    m.put("warm", sent < warmCount);
                    p.send(new ProducerRecord<>(in, null, System.currentTimeMillis(), r.key, Json.write(m)));
                    sent++;
                    BessProducer.pace(start, sent, rate);
                }
            }
            p.flush();
        }
        long expected = total - warmCount;
        long deadline = System.currentTimeMillis() + 20_000;
        while (latencies.size() < expected && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        stop.set(true);
        reader.join();

        List<Long> l;
        synchronized (latencies) {
            l = new ArrayList<>(latencies);
        }
        Collections.sort(l);
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("summary", "latency");
        res.put("out", out);
        res.put("rate", rate);
        res.put("sent_measured", expected);
        res.put("received", l.size());
        if (!l.isEmpty()) {
            double sum = 0;
            for (long v : l) {
                sum += v;
            }
            res.put("avg_ms", Json.round(sum / l.size(), 2));
            res.put("p50_ms", pct(l, 50));
            res.put("p95_ms", pct(l, 95));
            res.put("p99_ms", pct(l, 99));
            res.put("max_ms", l.get(l.size() - 1));
        }
        System.out.println(Json.write(res));
    }

    private static long pct(List<Long> sorted, double p) {
        int idx = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, idx)));
    }
}
