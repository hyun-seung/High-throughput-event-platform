package dev.eventlab;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.stereotype.Component;

/** Reports only the effective codec; never exports connection properties or credentials. */
@Component
@Profile({"api", "prepare"})
class ProducerInfo {
    ProducerInfo(ProducerFactory<String, byte[]> factory, MeterRegistry meters) {
        String codec=factory.getConfigurationProperties()
                .getOrDefault(ProducerConfig.COMPRESSION_TYPE_CONFIG,"none").toString();
        Gauge.builder("lab.producer.codec", () -> 1).tag("codec",codec).register(meters);
    }
}
