package dev.eventlab;

import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

import static org.junit.jupiter.api.Assertions.*;

class ProfileTest {
    private ConfigurableApplicationContext start(String profile, String... overrides) {
        var arguments=new java.util.ArrayList<>(java.util.List.of("--LAB_DB_PASSWORD=unused", "--LAB_INSTANCE=test01",
                "--lab.listeners=false", "--spring.main.banner-mode=off", "--spring.kafka.admin.auto-create=false", "--logging.level.root=WARN"));
        arguments.addAll(java.util.List.of(overrides));
        return new SpringApplicationBuilder(EventLab.class)
                .web(WebApplicationType.NONE)
                .profiles(profile)
                .run(arguments.toArray(String[]::new));
    }

    @Test
    void admissionDoesNotRequireAnOpenTransaction() {
        try (var context = start("api")) {
            var producer = context.getBean(DefaultKafkaProducerFactory.class);
            var settings = producer.getConfigurationProperties();
            assertFalse(producer.transactionCapable());
            assertEquals("all", settings.get("acks"));
            assertEquals("true", String.valueOf(settings.get("enable.idempotence")));
            assertTrue(Integer.parseInt(settings.get("max.in.flight.requests.per.connection").toString()) <= 5);
        }
    }

    @Test
    void prepareOwnsTransactionalOutputAndUsesAnInstancePrefix() {
        try (var context = start("prepare")) {
            var producer = context.getBean(DefaultKafkaProducerFactory.class);
            assertTrue(producer.transactionCapable());
            assertEquals("lab-prepare-test01-", producer.getTransactionIdPrefix());
            verifyConsumer(context, "lab-prepare-v1");
        }
    }

    @Test
    void sinkDoesNotReadAbortedOutputOrAutoCommit() {
        try (var context = start("sink")) {
            verifyConsumer(context, "lab-sink-v1");
            assertFalse(context.getBean(DefaultKafkaProducerFactory.class).transactionCapable());
        }
    }

    @Test
    void exposesEffectiveUncompressedCodecForBothProducers() {
        for(String role:java.util.List.of("api","prepare")) {
            try(var context=start(role,"--spring.kafka.producer.compression-type=none")) {
                assertEquals("none",context.getBean(DefaultKafkaProducerFactory.class).getConfigurationProperties().get("compression.type"));
                assertEquals(1,context.getBean(io.micrometer.core.instrument.MeterRegistry.class)
                        .get("lab.producer.codec").tag("codec","none").gauge().value());
            }
        }
    }

    private void verifyConsumer(ConfigurableApplicationContext context, String group) {
        var consumer = context.getBean(ConsumerFactory.class).getConfigurationProperties();
        assertEquals(group, consumer.get("group.id"));
        assertEquals("read_committed", consumer.get("isolation.level"));
        assertEquals(Boolean.FALSE, consumer.get("enable.auto.commit"));
        var listener = context.getBean(org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory.class);
        assertTrue(listener.getContainerProperties().isFixTxOffsets());
    }
}
