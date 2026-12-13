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
        var api = new Admission(kafka, new SimpleMeterRegistry(), 1);
        var first = api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[]{1}));
        assertFalse(first.hasResult());
        assertEquals(429, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[]{1}))));
        pending.complete(null);
        assertEquals(202, status(first));
        when(kafka.send(anyString(), anyString(), any(byte[].class))).thenThrow(new IllegalStateException("immediate"));
        assertEquals(503, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[]{1}))));
        when(kafka.send(anyString(), anyString(), any(byte[].class))).thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")));
        assertEquals(503, status(api.accept(UUID.randomUUID(), UUID.randomUUID(), request(new byte[]{1}))));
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
