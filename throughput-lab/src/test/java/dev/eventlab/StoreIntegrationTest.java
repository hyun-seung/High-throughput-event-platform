package dev.eventlab;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="LAB_STORE_TEST", matches="true")
class StoreIntegrationTest {
    @ParameterizedTest
    @ValueSource(strings={"jdbc","unnest"})
    void originalsAndCompletionsPreserveDigestsAndRollback(String mode) {
        try(var context=new SpringApplicationBuilder(EventLab.class).web(WebApplicationType.NONE).profiles("prepare")
                .run("--LAB_INSTANCE=store-test-"+mode,"--lab.listeners=false","--lab.db-write="+mode,
                        "--spring.kafka.admin.auto-create=false","--spring.main.banner-mode=off","--logging.level.root=WARN")) {
            var store=context.getBean(EventStore.class);
            var jdbc=context.getBean(JdbcTemplate.class);
            var tx=context.getBean(TransactionTemplate.class);
            UUID run=UUID.randomUUID();EventKey a=new EventKey(run,UUID.randomUUID()),b=new EventKey(run,UUID.randomUUID()),c=new EventKey(run,UUID.randomUUID());
            byte[] one=LabDriver.payload(1),two=LabDriver.payload(2);
            var rowA=new EventStore.Row(a,EventKey.digest(one),one);
            var conflict=new EventStore.Row(a,EventKey.digest(two),two);
            var rowB=new EventStore.Row(b,EventKey.digest(two),two);
            var stored=store.save(List.of(rowA,rowA,conflict,rowB),true);
            assertEquals(2,stored.size());assertArrayEquals(rowA.digest(),stored.get(a));
            store.save(List.of(conflict,rowB),true);
            assertArrayEquals(one,jdbc.queryForObject("SELECT payload FROM processing.events WHERE run_id=? AND event_id=?",byte[].class,run,a.event()));
            // A new store instance reuses persisted facts after the original commit.
            var restarted=new EventStore(jdbc,tx,context.getBean(MeterRegistry.class),mode);
            restarted.save(List.of(rowA,rowB,rowA),false);
            assertEquals(2,jdbc.queryForObject("SELECT count(*) FROM history.completions WHERE run_id=?",Integer.class,run));
            var rowC=new EventStore.Row(c,rowA.digest(),one);
            assertThrows(IllegalStateException.class,()->store.save(List.of(rowC,conflict),false));
            assertEquals(0,jdbc.queryForObject("SELECT count(*) FROM history.completions WHERE run_id=? AND event_id=?",Integer.class,run,c.event()));
            assertArrayEquals(rowA.digest(),jdbc.queryForObject("SELECT digest FROM history.completions WHERE run_id=? AND event_id=?",byte[].class,run,a.event()));
            assertThrows(IllegalStateException.class,()->tx.execute(status->{store.save(List.of(rowC),true);throw new IllegalStateException("abort database transaction");}));
            assertEquals(0,jdbc.queryForObject("SELECT count(*) FROM processing.events WHERE run_id=? AND event_id=?",Integer.class,run,c.event()));
        }
    }
}
