package dev.eventlab;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.Counter;
import java.util.concurrent.TimeUnit;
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
    static final String ACK_HEADER = "X-Lab-Producer-Ack-Mono-Ns";
    record Outcome(int status, long callbackNs) {
        Outcome(int status) { this(status, 0); }
    }
    private final MeterRegistry meters;
    private final Timer bodyRead, sendCall, sendCompletion, mvcLifecycle, servletLifecycle;
    private final Counter callbackSuccess, callbackFailure;
    void completed(long started, boolean servlet) {
        (servlet?servletLifecycle:mvcLifecycle).record(System.nanoTime()-started,TimeUnit.NANOSECONDS);
    }

    Admission(KafkaTemplate<String, byte[]> kafka, MeterRegistry meters,
              @Value("${lab.admission-slots:512}") int limit) {
        this.kafka = kafka; this.meters = meters; slots = new Semaphore(limit);
        meters.gauge("lab.admission.inflight", slots, s -> limit - s.availablePermits());
        bodyRead=meters.timer("lab.admission.body.read");
        sendCall=meters.timer("lab.admission.send.call");
        sendCompletion=meters.timer("lab.admission.send.completion");
        mvcLifecycle=meters.timer("lab.admission.http.lifecycle","transport","mvc");
        servletLifecycle=meters.timer("lab.admission.http.lifecycle","transport","servlet");
        callbackSuccess=meters.counter("lab.admission.kafka.callbacks","outcome","success");
        callbackFailure=meters.counter("lab.admission.kafka.callbacks","outcome","failure");
    }
    @PostMapping("/runs/{runId}/events/{eventId}")
    DeferredResult<ResponseEntity<Void>> accept(@PathVariable UUID runId, @PathVariable UUID eventId,
                                               HttpServletRequest request) {
        long started=System.nanoTime();
        var result = new DeferredResult<ResponseEntity<Void>>(17000L);
        result.onCompletion(() -> completed(started,false));
        IntPredicate response = status -> result.setResult(ResponseEntity.status(status).build());
        result.onTimeout(() -> respond(503, response));
        publish(runId,eventId,request).whenComplete((outcome,error) -> {
            if(error!=null) {respond(503,response);return;}
            if(outcome.status()==202) {
                if(result.setResult(ResponseEntity.status(202).header(ACK_HEADER,Long.toString(outcome.callbackNs())).build()))
                    meters.counter("lab.admission.responses","status","202").increment();
            } else respond(outcome.status(),response);
        });
        return result;
    }
    // Both HTTP transports share admission limits and broker outcome handling.
    CompletableFuture<Outcome> publish(UUID runId,UUID eventId,HttpServletRequest request) {
        var result = new CompletableFuture<Outcome>();
        if (!slots.tryAcquire()) { result.complete(new Outcome(429)); return result; }
        var released = new AtomicBoolean();
        Runnable release = () -> { if (released.compareAndSet(false,true)) slots.release(); };
        try {
            long length=request.getContentLengthLong();
            if(length>65536) { release.run();result.complete(new Outcome(413));return result; }
            // Bound unknown-length bodies, and avoid an 8KiB scratch buffer for small known bodies.
            int bound=length>=0?(int)length+1:65537;
            long reading=System.nanoTime();
            byte[] body;
            try {body=request.getInputStream().readNBytes(bound);}
            finally {bodyRead.record(System.nanoTime()-reading,TimeUnit.NANOSECONDS);}
            if(body.length==0||body.length>65536) {release.run();result.complete(new Outcome(body.length==0?400:413));return result;}
            String key=new EventKey(runId,eventId).toString();
            long sending=System.nanoTime();
            java.util.concurrent.CompletableFuture<org.springframework.kafka.support.SendResult<String,byte[]>> sentFuture;
            try {sentFuture=kafka.send("lab.input.v1",key,body);}
            finally {sendCall.record(System.nanoTime()-sending,TimeUnit.NANOSECONDS);}
            sentFuture.whenComplete((sent,error) -> {
                long callback=System.nanoTime();
                sendCompletion.record(callback-sending,TimeUnit.NANOSECONDS);
                (error==null?callbackSuccess:callbackFailure).increment();
                release.run();
                if(error!=null)LOG.warn("Kafka admission failed: {}",error.toString());
                result.complete(new Outcome(error==null?202:503,error==null?callback:0));
            });
        } catch(IOException|RuntimeException error) {
            release.run();LOG.warn("Admission failed: {}",error.toString());result.complete(new Outcome(503));
        }
        return result;
    }
    void respond(int status,IntPredicate response) {
        if(response.test(status))meters.counter("lab.admission.responses","status",Integer.toString(status)).increment();
    }
}
