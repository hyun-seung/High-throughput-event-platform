package dev.eventlab;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.http.ResponseEntity;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AdmissionTest {
    @SuppressWarnings("unchecked")
    @Test void ackBackpressureAndEveryProducerFailureReleaseSlots() {
        KafkaTemplate<String, byte[]> kafka = mock(KafkaTemplate.class);
        var pending = new CompletableFuture<SendResult<String, byte[]>>();
        when(kafka.send(anyString(), anyString(), any(byte[].class))).thenReturn(pending);
        var meters=new SimpleMeterRegistry();
        var api = new Admission(kafka, meters, 1);
        var first = api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[]{1}));
        assertFalse(first.hasResult());
        assertEquals(0,meters.get("lab.admission.kafka.callbacks").tag("outcome","success").counter().count());
        assertEquals(1,meters.get("lab.admission.body.read").timer().count());
        assertEquals(1,meters.get("lab.admission.send.call").timer().count());
        assertEquals(0,meters.get("lab.admission.send.completion").timer().count());
        assertEquals(429, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[]{1}))));
        pending.complete(null);
        assertEquals(202, status(first));
        assertTrue(Long.parseLong(((ResponseEntity<?>)first.getResult()).getHeaders().getFirst(Admission.ACK_HEADER))>0);
        assertEquals(1,meters.get("lab.admission.kafka.callbacks").tag("outcome","success").counter().count());
        when(kafka.send(anyString(), anyString(), any(byte[].class))).thenThrow(new IllegalStateException("immediate"));
        assertEquals(503, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[]{1}))));
        when(kafka.send(anyString(), anyString(), any(byte[].class))).thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")));
        assertEquals(503, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[]{1}))));
        assertEquals(1,meters.get("lab.admission.kafka.callbacks").tag("outcome","failure").counter().count());
        assertEquals(400, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[0]))));
        assertEquals(413, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[65537]))));
        when(kafka.send(anyString(), anyString(), any(byte[].class))).thenReturn(CompletableFuture.completedFuture(null));
        assertEquals(202, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[65536]))));
    }
    private MockHttpServletRequest request(byte[] body) {
        var request = new MockHttpServletRequest(); request.setContent(body); return request;
    }
    private int status(org.springframework.web.context.request.async.DeferredResult<ResponseEntity<Void>> result) {
        return ((ResponseEntity<?>) result.getResult()).getStatusCode().value();
    }
}
