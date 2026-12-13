package dev.eventlab;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import java.util.List;

@Component
@Profile("sink")
class Sink {
    private final EventStore store;
    private final Faults faults;
    private final MeterRegistry meters;
    Sink(EventStore store, Faults faults, MeterRegistry meters) {
        this.store = store; this.faults = faults; this.meters = meters;
    }
    @KafkaListener(topics = "lab.ready.v1", autoStartup = "${lab.listeners:true}")
    void consume(List<ConsumerRecord<String, byte[]>> records) {
        long start = System.nanoTime();
        store.save(records.stream().map(r -> {
            if (r.value().length != 32) throw new IllegalArgumentException("Invalid digest");
            return new EventStore.Row(EventKey.parse(r.key()), r.value(), null);
        }).toList(), false);
        records.forEach(r -> faults.hit("after-history", r.key()));
        meters.summary("lab.batch.records", "stage", "sink").record(records.size());
        meters.timer("lab.processing.batch", "stage", "sink").record(
                System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
    }
}
