package dev.eventlab;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.*;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.mock.web.*;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ApiTransportTest {
    @SuppressWarnings("unchecked")
    @Test void servletWaitsForAckAndTimeoutDoesNotReleaseProducerSlot() throws Exception {
        KafkaTemplate<String,byte[]> kafka=mock(KafkaTemplate.class);
        var pending=new CompletableFuture<SendResult<String,byte[]>>();
        when(kafka.send(anyString(),anyString(),any(byte[].class))).thenReturn(pending);
        var servlet=new ApiTransport.DirectServlet(new Admission(kafka,new SimpleMeterRegistry(),1));
        var first=request(new byte[]{1});var response=new MockHttpServletResponse();
        servlet.service((ServletRequest)first,(ServletResponse)response);
        assertTrue(first.isAsyncStarted());assertNotEquals(202,response.getStatus());
        var saturated=new MockHttpServletResponse();servlet.service((ServletRequest)request(new byte[]{1}),(ServletResponse)saturated);
        assertEquals(429,saturated.getStatus());
        var async=(MockAsyncContext)first.getAsyncContext();
        for(var listener:async.getListeners())listener.onTimeout(new AsyncEvent(async,first,response));
        assertEquals(503,response.getStatus());assertNull(response.getHeader(Admission.ACK_HEADER));
        var stillPending=new MockHttpServletResponse();servlet.service((ServletRequest)request(new byte[]{1}),(ServletResponse)stillPending);
        assertEquals(429,stillPending.getStatus());
        pending.complete(null);assertEquals(503,response.getStatus());
        var next=new MockHttpServletResponse();servlet.service((ServletRequest)request(new byte[]{1}),(ServletResponse)next);
        assertEquals(202,next.getStatus());assertTrue(Long.parseLong(next.getHeader(Admission.ACK_HEADER))>0);
    }
    @SuppressWarnings("unchecked")
    @Test void servletValidatesIdsAndBoundsKnownAndChunkedBodies() throws Exception {
        KafkaTemplate<String,byte[]> kafka=mock(KafkaTemplate.class);
        when(kafka.send(anyString(),anyString(),any(byte[].class))).thenReturn(CompletableFuture.completedFuture(null));
        var servlet=new ApiTransport.DirectServlet(new Admission(kafka,new SimpleMeterRegistry(),1));
        for(int size:new int[]{0,65537,65536}) {
            var response=new MockHttpServletResponse();servlet.service((ServletRequest)request(new byte[size]),(ServletResponse)response);
            assertEquals(size==0?400:size>65536?413:202,response.getStatus());
        }
        var chunked=new MockHttpServletRequest(){@Override public long getContentLengthLong(){return -1;}};
        configure(chunked,new byte[131072]);var response=new MockHttpServletResponse();
        servlet.service((ServletRequest)chunked,(ServletResponse)response);assertEquals(413,response.getStatus());
        var invalid=request(new byte[]{1});invalid.setPathInfo("/invalid/events/invalid");
        response=new MockHttpServletResponse();servlet.service((ServletRequest)invalid,(ServletResponse)response);assertEquals(400,response.getStatus());
    }
    private MockHttpServletRequest request(byte[] body) {var r=new MockHttpServletRequest();configure(r,body);return r;}
    private void configure(MockHttpServletRequest request,byte[] body) {
        request.setMethod("POST");request.setServletPath("/runs");request.setPathInfo("/"+UUID.randomUUID()+"/events/"+UUID.randomUUID());
        request.setAsyncSupported(true);request.setContent(body);
    }
}
