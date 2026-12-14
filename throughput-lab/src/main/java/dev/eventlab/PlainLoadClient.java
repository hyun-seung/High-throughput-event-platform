package dev.eventlab;

import java.io.IOException;
import java.net.*;
import java.nio.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Local-only HTTP/1.1 test transport. Empty responses only; no retries or pipelining. */
final class PlainLoadClient implements AutoCloseable {
    @FunctionalInterface interface Completion {void complete(int index,int status,long at,long producerAckNs);}
    record Reply(int status,boolean close,long producerAckNs) {}
    final Selector selector=Selector.open();
    final InetSocketAddress address;
    final String host;
    final Completion completion;
    final ArrayDeque<Connection> idle=new ArrayDeque<>();
    final List<Connection> connections=new ArrayList<>();
    boolean closed;
    int pending;
    final class Connection {
        SocketChannel channel;SelectionKey key;
        ByteBuffer input=ByteBuffer.allocate(8192),output;
        int index=-1;long sent;
    }
    PlainLoadClient(String base,int capacity,Completion completion) throws IOException {
        URI uri=URI.create(base);
        if(!uri.getScheme().equals("http")||!Set.of("api","localhost","127.0.0.1").contains(uri.getHost()))throw new IllegalArgumentException("NIO transport is limited to local HTTP test endpoints");
        int port=uri.getPort()==-1?80:uri.getPort();host=uri.getHost()+":"+port;
        address=new InetSocketAddress(uri.getHost(),port);this.completion=completion;
        for(int i=0;i<capacity;i++){var c=new Connection();connections.add(c);connect(c);}
        long deadline=System.nanoTime()+30_000_000_000L;
        while(idle.size()<capacity){pump();if(System.nanoTime()>deadline)throw new IOException("Local connection setup timeout");java.util.concurrent.locks.LockSupport.parkNanos(100_000);}
    }
    void connect(Connection c) throws IOException {
        if(c.key!=null)c.key.cancel();if(c.channel!=null)c.channel.close();
        c.input.clear();c.output=null;c.channel=SocketChannel.open();c.channel.configureBlocking(false);
        c.channel.setOption(StandardSocketOptions.TCP_NODELAY,true);
        boolean connected=c.channel.connect(address);
        c.key=c.channel.register(selector,connected?SelectionKey.OP_READ:SelectionKey.OP_CONNECT,c);
        if(connected)idle.add(c);
    }
    boolean available(){return !idle.isEmpty();}
    void send(int index,UUID run,UUID event,byte[] payload) throws IOException {
        var c=idle.remove();c.index=index;c.sent=System.nanoTime();pending++;
        byte[] header=("POST /runs/"+run+"/events/"+event+" HTTP/1.1\r\nHost: "+host+"\r\nContent-Type: application/octet-stream\r\nContent-Length: "+payload.length+"\r\nConnection: keep-alive\r\n\r\n").getBytes(StandardCharsets.US_ASCII);
        c.output=ByteBuffer.allocate(header.length+payload.length).put(header).put(payload);c.output.flip();
        c.key.interestOps(SelectionKey.OP_READ|SelectionKey.OP_WRITE);
    }
    void finish(Connection c,int status,boolean reconnect) throws IOException {finish(c,status,reconnect,0);}
    void finish(Connection c,int status,boolean reconnect,long producerAckNs) throws IOException {
        if(c.index>=0){int index=c.index;c.index=-1;pending--;completion.complete(index,status,System.nanoTime(),producerAckNs);}
        c.input.clear();c.output=null;
        if(reconnect){idle.remove(c);connect(c);}else{c.key.interestOps(SelectionKey.OP_READ);idle.add(c);}
    }
    void pump() throws IOException {
        selector.selectNow();var iterator=selector.selectedKeys().iterator();
        while(iterator.hasNext()) {
            var key=iterator.next();iterator.remove();if(!key.isValid())continue;
            var c=(Connection)key.attachment();
            try {
                if(key.isConnectable()) {if(c.channel.finishConnect()){key.interestOps(SelectionKey.OP_READ);idle.add(c);}continue;}
                if(key.isWritable()&&c.output!=null){c.channel.write(c.output);if(!c.output.hasRemaining())key.interestOps(SelectionKey.OP_READ);}
                if(key.isReadable()) {
                    int read=c.channel.read(c.input);
                    if(read<0){if(c.index>=0){var reply=decode(c.input.array(),c.input.position(),true);finish(c,reply==null?0:reply.status(),true,reply==null?0:reply.producerAckNs());}else{idle.remove(c);connect(c);}continue;}
                    if(read>0&&c.index>=0){var reply=decode(c.input.array(),c.input.position(),false);if(reply!=null)finish(c,reply.status(),reply.close(),reply.producerAckNs());}
                    if(!c.input.hasRemaining())throw new IOException("Unexpected response size");
                }
            }catch(IOException|CancelledKeyException error){finish(c,0,true);}
        }
        long now=System.nanoTime();
        for(var c:connections)if(c.index>=0&&now-c.sent>20_000_000_000L)finish(c,0,true);
    }
    static Reply decode(byte[] bytes,int length,boolean eof) throws IOException {
        int end=-1;
        for(int i=3;i<length;i++)if(bytes[i-3]=='\r'&&bytes[i-2]=='\n'&&bytes[i-1]=='\r'&&bytes[i]=='\n'){end=i+1;break;}
        if(end<0){if(eof)throw new IOException("Incomplete headers");return null;}
        String header=new String(bytes,0,end,StandardCharsets.US_ASCII).toLowerCase(Locale.ROOT);
        String[] lines=header.split("\r\n");
        if(!lines[0].matches("http/1\\.[01] [1-5][0-9][0-9]( .*)?"))throw new IOException("Invalid status line");
        int status=Integer.parseInt(lines[0].substring(9,12));boolean close=header.contains("\r\nconnection: close\r\n");
        Long contentLength=null,producerAck=null;boolean chunked=false;
        for(String line:lines) {
            if(line.startsWith("x-lab-producer-ack-mono-ns:")) {
                if(producerAck!=null)throw new IOException("Duplicate producer timestamp");
                try {producerAck=Long.parseLong(line.substring(line.indexOf(':')+1).trim());}
                catch(NumberFormatException invalid){throw new IOException("Invalid producer timestamp",invalid);}
                if(producerAck<=0)throw new IOException("Invalid producer timestamp");
            }
            if(line.startsWith("content-length:")) {try{long n=Long.parseLong(line.substring(15).trim());if(contentLength!=null&&contentLength!=n)throw new IOException("Conflicting lengths");contentLength=n;}catch(NumberFormatException e){throw new IOException(e);}}
            if(line.startsWith("transfer-encoding:")){if(!line.substring(18).trim().equals("chunked"))throw new IOException("Unsupported encoding");chunked=true;}
        }
        if(chunked&&contentLength!=null)throw new IOException("Ambiguous response framing");
        if(contentLength!=null){if(contentLength!=0||length!=end)throw new IOException("Expected an empty response");return new Reply(status,close,producerAck==null?0:producerAck);}
        if(chunked){byte[] terminal="0\r\n\r\n".getBytes(StandardCharsets.US_ASCII);int n=length-end;
            for(int i=0;i<Math.min(n,terminal.length);i++)if(bytes[end+i]!=terminal[i])throw new IOException("Expected an empty chunked response");
            if(n<terminal.length){if(eof)throw new IOException("Truncated chunk");return null;}
            if(n!=terminal.length)throw new IOException("Unexpected trailing bytes");return new Reply(status,close,producerAck==null?0:producerAck);
        }
        if(eof&&length==end)return new Reply(status,true,producerAck==null?0:producerAck);
        if(length>end)throw new IOException("Expected an empty close-delimited response");
        return null;
    }
    @Override public void close() throws IOException {closed=true;for(var c:connections)if(c.channel!=null)c.channel.close();selector.close();}
}
