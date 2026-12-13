package dev.eventlab;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.nio.file.*;
import java.io.IOException;

/** Local harness only: one durable marker makes a restarted process progress. */
@Component
class Faults {
    private final String point;
    private final String run;
    private final Path marker;
    Faults(@Value("${lab.fault:off}") String point, @Value("${lab.fault-run:}") String run,
           @Value("${lab.fault-marker:/private/tmp/event-lab-fault}") String marker) {
        this.point = point;
        this.run = run;
        this.marker = Path.of(marker);
    }
    void hit(String current, String key) {
        if (!point.equals(current) || !key.startsWith(run + "/")) return;
        try { Files.createFile(marker); }
        catch (FileAlreadyExistsException e) { return; }
        catch (IOException e) { throw new IllegalStateException(e); }
        if (current.equals("abort-kafka")) throw new IllegalStateException("Injected Kafka transaction abort");
        Runtime.getRuntime().halt(91);
    }
}
