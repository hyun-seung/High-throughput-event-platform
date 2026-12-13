package dev.eventlab;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;

@Component
@Profile("prepare")
class Prepare {
    private final EventStore store;
    private final KafkaTemplate<String, byte[]> kafka;
    private final Faults faults;
    private final MeterRegistry meters;
    private final PolicyLookup policies;
    Prepare(EventStore store, KafkaTemplate<String, byte[]> kafka, Faults faults, MeterRegistry meters,
            PolicyLookup policies) {
        this.store = store; this.kafka = kafka; this.faults = faults; this.meters = meters; this.policies = policies;
    }
    @KafkaListener(topics = "lab.input.v1", autoStartup = "${lab.listeners:true}")
    void consume(List<ConsumerRecord<String, byte[]>> records) {
        long start = System.nanoTime();
        var rows = records.stream().map(r -> new EventStore.Row(EventKey.parse(r.key()),
                EventKey.digest(r.value()), r.value())).toList();
        policies.check();
        var stored = store.save(rows, true);
        records.forEach(r -> faults.hit("after-original", r.key()));
        var sends = new ArrayList<CompletableFuture<?>>();
        for (int i = 0; i < records.size(); i++) {
            var r = records.get(i);
            var row = rows.get(i);
            boolean same = Arrays.equals(stored.get(row.key()), row.digest());
            byte[] value = same ? row.digest() : (r.topic() + ":" + r.partition() + ":" + r.offset()
                    + ":digest-conflict").getBytes(StandardCharsets.UTF_8);
            sends.add(kafka.send(same ? "lab.ready.v1" : "lab.conflict.v1", r.key(), value));
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();
        records.forEach(r -> faults.hit("abort-kafka", r.key()));
        meters.summary("lab.batch.records", "stage", "prepare").record(records.size());
        meters.timer("lab.processing.batch", "stage", "prepare").record(
                System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
    }
}
