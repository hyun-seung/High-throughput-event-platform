package dev.eventlab;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import static org.junit.jupiter.api.Assertions.*;

class PlainLoadClientTest {
    private PlainLoadClient.Reply decode(String value,boolean eof)throws IOException {byte[] b=value.getBytes(StandardCharsets.US_ASCII);return PlainLoadClient.decode(b,b.length,eof);}
    @Test void neverAcceptsAnIncompleteOrAmbiguousResponse()throws Exception {
        assertNull(decode("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n",false));
        assertEquals(202,decode("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n",false).status());
        assertNull(decode("HTTP/1.1 202 Accepted\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n",false));
        assertEquals(202,decode("HTTP/1.1 202 Accepted\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",false).status());
        assertTrue(decode("HTTP/1.1 503 Unavailable\r\nConnection: close\r\n\r\n",true).close());
        assertEquals(1797183816680323000L,decode("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nX-Lab-Producer-Ack-Mono-Ns: 1797183816680323000\r\n\r\n",false).producerAckNs());
        assertThrows(IOException.class,()->decode("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nX-Lab-Producer-Ack-Mono-Ns: invalid\r\n\r\n",false));
        assertThrows(IOException.class,()->decode("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nX-Lab-Producer-Ack-Mono-Ns: 1\r\nX-Lab-Producer-Ack-Mono-Ns: 2\r\n\r\n",false));
        assertThrows(IOException.class,()->decode("HTTP/1.1 202 Accepted\r\nContent-Length: 1\r\n\r\nx",false));
        assertThrows(IOException.class,()->decode("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",false));
    }
}
