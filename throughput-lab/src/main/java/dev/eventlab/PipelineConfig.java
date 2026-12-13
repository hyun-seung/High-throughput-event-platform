package dev.eventlab;

import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.*;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@Profile({"prepare", "sink"})
class PipelineConfig {
    @Bean("dbTransactionManager")
    JdbcTransactionManager dbTransactionManager(DataSource source) { return new JdbcTransactionManager(source); }

    @Bean
    TransactionTemplate databaseTransaction(@Qualifier("dbTransactionManager") JdbcTransactionManager manager) {
        return new TransactionTemplate(manager);
    }

    @Bean("kafkaTransactionManager")
    @Profile("prepare")
    KafkaTransactionManager<String, byte[]> kafkaTransactionManager(ProducerFactory<String, byte[]> factory) {
        return new KafkaTransactionManager<>(factory);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, byte[]> kafkaListenerContainerFactory(
            ConsumerFactory<String, byte[]> consumers,
            @Value("${spring.kafka.listener.concurrency}") int concurrency,
            org.springframework.beans.factory.ObjectProvider<KafkaTransactionManager<String, byte[]>> transactions) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, byte[]>();
        factory.setConsumerFactory(consumers);
        factory.setBatchListener(true);
        factory.setConcurrency(concurrency);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        // Commit/abort markers are offsets too; exclude their false end-of-log lag.
        factory.getContainerProperties().setFixTxOffsets(true);
        var transaction = transactions.getIfAvailable();
        if (transaction != null) {
            factory.getContainerProperties().setKafkaAwareTransactionManager(transaction);
            factory.setAfterRollbackProcessor(new DefaultAfterRollbackProcessor<>(
                    (record, error) -> { throw new IllegalStateException("Cannot skip input", error); },
                    new FixedBackOff(500, FixedBackOff.UNLIMITED_ATTEMPTS)));
        } else {
            factory.setCommonErrorHandler(new DefaultErrorHandler(
                    (record, error) -> { throw new IllegalStateException("Cannot skip output", error); },
                    new FixedBackOff(500, FixedBackOff.UNLIMITED_ATTEMPTS)));
        }
        return factory;
    }
}
