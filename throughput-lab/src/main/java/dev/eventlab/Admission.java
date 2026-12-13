package dev.eventlab;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.async.DeferredResult;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntPredicate;

@RestController
@Profile("api")
class Admission {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(Admission.class);
    private final KafkaTemplate<String, byte[]> kafka;
    private final Semaphore slots;
    private final MeterRegistry meters;

    Admission(KafkaTemplate<String, byte[]> kafka, MeterRegistry meters,
              @Value("${lab.admission-slots:512}") int limit) {
        this.kafka = kafka; this.meters = meters; slots = new Semaphore(limit);
        meters.gauge("lab.admission.inflight", slots, s -> limit - s.availablePermits());
    }
    @PostMapping("/runs/{runId}/events/{eventId}")
    DeferredResult<ResponseEntity<Void>> accept(@PathVariable UUID runId, @PathVariable UUID eventId,
                                               HttpServletRequest request) {
        var result = new DeferredResult<ResponseEntity<Void>>(17000L);
        IntPredicate response = status -> result.setResult(ResponseEntity.status(status).build());
        result.onTimeout(() -> respond(503, response));
        publish(runId,eventId,request).whenComplete((status,error) -> respond(error==null?status:503,response));
        return result;
    }
    // Both HTTP transports share admission limits and broker outcome handling.
    CompletableFuture<Integer> publish(UUID runId,UUID eventId,HttpServletRequest request) {
        var result = new CompletableFuture<Integer>();
        if (!slots.tryAcquire()) { result.complete(429); return result; }
        var released = new AtomicBoolean();
        Runnable release = () -> { if (released.compareAndSet(false,true)) slots.release(); };
        try {
            long length=request.getContentLengthLong();
            if(length>65536) { release.run();result.complete(413);return result; }
            // Bound unknown-length bodies, and avoid an 8KiB scratch buffer for small known bodies.
            int bound=length>=0?(int)length+1:65537;
            byte[] body=request.getInputStream().readNBytes(bound);
            if(body.length==0||body.length>65536) {release.run();result.complete(body.length==0?400:413);return result;}
            kafka.send("lab.input.v1",new EventKey(runId,eventId).toString(),body).whenComplete((sent,error) -> {
                release.run();
                if(error!=null)LOG.warn("Kafka admission failed: {}",error.toString());
                result.complete(error==null?202:503);
            });
        } catch(IOException|RuntimeException error) {
            release.run();LOG.warn("Admission failed: {}",error.toString());result.complete(503);
        }
        return result;
    }
    void respond(int status,IntPredicate response) {
        if(response.test(status))meters.counter("lab.admission.responses","status",Integer.toString(status)).increment();
    }
}
