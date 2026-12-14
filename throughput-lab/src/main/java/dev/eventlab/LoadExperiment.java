package dev.eventlab;

import com.sun.management.OperatingSystemMXBean;
import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.lang.management.ManagementFactory;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

/** Synthetic steady stream; independent observation never shares the HTTP executor. */
public final class LoadExperiment {
    static final int CORPUS_SIZE = 4096;
    static final byte[][] CORPUS = new byte[CORPUS_SIZE][];
    static { for (int i = 0; i < CORPUS_SIZE; i++) CORPUS[i] = LabDriver.payload(i); }
    static final long NS = 1_000_000_000L;
    static long epoch() { var now = Instant.now(); return now.getEpochSecond() * NS + now.getNano(); }
    static long cpu() { return ((OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime(); }
    static void properties(Path file, Properties p) throws IOException {
        Path temporary=file.resolveSibling(file.getFileName()+".tmp");
        try(var writer=Files.newBufferedWriter(temporary)) {p.store(writer,"synthetic experiment");}
        Files.move(temporary,file,StandardCopyOption.REPLACE_EXISTING,StandardCopyOption.ATOMIC_MOVE);
    }
    static void mark(Path file, String value) throws IOException {
        Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
        Files.writeString(temporary, value);
        Files.move(temporary, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
    static void publish(Path output,Path destination) throws IOException {
        if(output.equals(destination))return;
        Files.createDirectories(destination);
        try(var files=Files.list(output)) {
            for(Path file:files.toList())if(Files.isRegularFile(file))Files.copy(file,destination.resolve(file.getFileName()),StandardCopyOption.REPLACE_EXISTING);
        }
    }
    record Progress(int high,BitSet issued) {
        static Progress parse(String value) {
            String[] parts=value.trim().split(":",-1);
            if(parts.length!=2)throw new IllegalArgumentException("Invalid progress record");
            int high=Integer.parseInt(parts[0]);
            if(high < -1)throw new IllegalArgumentException("Invalid progress high water mark");
            return new Progress(high,BitSet.valueOf(Base64.getDecoder().decode(parts[1])));
        }
        java.util.stream.IntStream issuedFrom(int next) {
            return java.util.stream.IntStream.rangeClosed(next,high).filter(issued::get);
        }
    }
    static void progress(Path output,int high,BitSet issued) throws IOException {
        mark(output.resolve("sent.txt"),high+":"+Base64.getEncoder().encodeToString(issued.toByteArray()));
    }
    static Properties props(Object... entries) {
        var p = new Properties(); for (int i=0;i<entries.length;i+=2) p.setProperty(entries[i].toString(), entries[i+1].toString()); return p;
    }
    static HttpRequest request(String base, UUID run, UUID id, byte[] body) {
        return HttpRequest.newBuilder(URI.create(base + "/runs/" + run + "/events/" + id))
                .timeout(Duration.ofSeconds(20)).header("Content-Type","application/octet-stream")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
    }
    public static void echo() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1",38100), 1024);
        server.createContext("/runs/", exchange -> {
            try (exchange) { exchange.getRequestBody().readNBytes(65537); exchange.sendResponseHeaders(202,-1); }
        });
        server.setExecutor(Executors.newFixedThreadPool(8)); server.start();
        System.out.println("Synthetic HTTP ceiling on 38100 (no Kafka or database)");
    }
    public static void run(String[] args) throws Exception {
        int rate = Integer.parseInt(args[1]), seconds = Integer.parseInt(args[2]);
        int warm = Integer.parseInt(System.getenv().getOrDefault("LAB_WARM_SECONDS","5"));
        String mode = System.getenv().getOrDefault("LAB_OBSERVATION","process-pending");
        int poll = Integer.parseInt(System.getenv().getOrDefault("LAB_OBSERVE_MS","50"));
        Path destination = Path.of(args[3]).toAbsolutePath();
        Path output = "1".equals(System.getenv("LAB_LOCAL_EVIDENCE")) ? Files.createTempDirectory("event-lab-measure-") : destination;
        Files.createDirectories(output);
        if (rate<1 || seconds<1 || warm<1 || !Set.of("off","inline-all","process-all","process-pending").contains(mode)) throw new IllegalArgumentException("Invalid experiment settings");
        int total = Math.multiplyExact(rate,warm+seconds);
        UUID run = UUID.randomUUID(); UUID[] ids = new UUID[total];
        for (int i=0;i<total;i++) ids[i]=LabDriver.id(i);
        long[] began = new long[total], ack = new long[total], producerAck = new long[total]; int[] statuses = new int[total];
        var issued=new BitSet(total);
        var futures = new ArrayList<CompletableFuture<?>>(); int driverSlots = Integer.parseInt(System.getenv().getOrDefault("LAB_DRIVER_SLOTS","512"));
        var slots = new Semaphore(driverSlots);
        String clientKind=System.getenv().getOrDefault("LAB_HTTP_CLIENT","jdk");
        if(!Set.of("jdk","nio").contains(clientKind))throw new IllegalArgumentException("Invalid HTTP client");
        PlainLoadClient raw=null;
        String base = System.getenv().getOrDefault("LAB_URL","http://127.0.0.1:38080");
        boolean echo = base.endsWith(":38100");
        if (echo && !mode.equals("off")) throw new IllegalArgumentException("Echo has no durable completions");
        Process observer = null; Thread inline = null; var inlineFailure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        long cpuStart=0,cpuEnd=0,origin=0,start=0,finish=0,clockUncertainty=0,clockDrift=0; int missedClock=0,missedSlots=0;
        try (var executor=Executors.newFixedThreadPool(8);
             var client=HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).executor(executor).build()) {
            // Initialise producer metadata without charging it to the steady stream.
            UUID init=UUID.randomUUID();
            for(int i=0;i<20;i++) {
                int tries=0;
                while(client.send(request(base,init,LabDriver.id(i),CORPUS[i]),HttpResponse.BodyHandlers.discarding()).statusCode()!=202) {
                    if(++tries>30) throw new IllegalStateException("Initialisation admission failed"); Thread.sleep(100);
                }
            }
            if (!echo) {
                long preflight=System.nanoTime()+90*NS;
                while(LabDriver.lag()!=0) {
                    if(System.nanoTime()>preflight)throw new AssertionError("Prior Kafka backlog not drained");
                    Thread.sleep(250);
                }
            }
            if (!mode.equals("off")) {
                String query=mode.endsWith("pending")?"pending":"all";
                if(mode.startsWith("process")) {
                    observer=new ProcessBuilder("bash","driver.sh","observe",run.toString(),""+total,output.toString(),query,""+poll)
                            .redirectErrorStream(true).redirectOutput(output.resolve("observer.log").toFile()).start();
                } else {
                    inline=Thread.ofPlatform().name("inline-completion-probe").start(() -> {
                        try { observe(run,total,output,query,poll); } catch(Throwable e) { inlineFailure.set(e); }
                    });
                }
                long deadline=System.nanoTime()+60*NS;
                while(!Files.exists(output.resolve("observer.ready"))) {
                    if(observer!=null&&!observer.isAlive()) throw new IllegalStateException("Observer startup failed");
                    if(inlineFailure.get()!=null) throw new IllegalStateException(inlineFailure.get());
                    if(System.nanoTime()>deadline) throw new IllegalStateException("Observer startup timeout");
                    Thread.sleep(20);
                }
            }
            if(clientKind.equals("nio"))raw=new PlainLoadClient(base,driverSlots,(index,status,at,producerAt)->{statuses[index]=status;ack[index]=at;producerAck[index]=producerAt;slots.release();});
            long clockBefore=System.nanoTime();origin=epoch();long clockAfter=System.nanoTime();
            start=clockBefore+(clockAfter-clockBefore)/2;clockUncertainty=(clockAfter-clockBefore)/2;
            finish=start+(long)(warm+seconds)*NS;
            properties(output.resolve("plan.properties"), props("run",run,"rate",rate,"warm_seconds",warm,"seconds",seconds,
                    "origin_epoch_ns",origin,"measure_start_epoch_ns",origin+warm*NS,"measure_end_epoch_ns",origin+(warm+seconds)*NS,
                    "measurement_protocol",4,"clock_uncertainty_ns",clockUncertainty,"journal_version",2,"generator_pid",ProcessHandle.current().pid(),"observer_mode",mode,"observer_poll_ms",poll,"http_client",clientKind,"corpus_size",CORPUS_SIZE));
            System.out.println("PLAN " + origin + " " + warm + " " + seconds);System.out.flush();
            long markAt=start,measureAt=start+(long)warm*NS;
            for(int i=0;i<total;i++) {
                long target=start+(long)i*NS/rate;
                while(System.nanoTime()<target) {if(raw!=null)raw.pump();LockSupport.parkNanos(Math.min(target-System.nanoTime(),raw==null?Long.MAX_VALUE:200_000));}
                if(raw!=null)raw.pump();
                long now=System.nanoTime();
                if(cpuStart==0&&now>=measureAt) cpuStart=cpu();
                if(now>markAt) { progress(output,i-1,issued);markAt=now+50_000_000; }
                if(now-target>100_000_000) { missedClock++;continue; }
                if(!slots.tryAcquire()) { missedSlots++;continue; }
                if(raw!=null&&!raw.available()){slots.release();missedSlots++;continue;}
                int index=i; began[i]=now;issued.set(i);
                try {
                    if(raw!=null){raw.send(i,run,ids[i],CORPUS[i%CORPUS_SIZE]);continue;}
                    var future=client.sendAsync(request(base,run,ids[i],CORPUS[i%CORPUS_SIZE]),HttpResponse.BodyHandlers.discarding())
                            .handle((response,error) -> {
                                statuses[index]=error==null?response.statusCode():0;ack[index]=System.nanoTime();
                                if(error==null) {
                                    producerAck[index]=response.headers().firstValueAsLong(Admission.ACK_HEADER).orElse(0);
                                }
                                slots.release();return null;
                            });
                    futures.add(future);
                } catch(RuntimeException e) { statuses[i]=0;ack[i]=System.nanoTime();slots.release(); }
            }
            while(System.nanoTime()<finish){if(raw!=null)raw.pump();LockSupport.parkNanos(Math.min(finish-System.nanoTime(),raw==null?Long.MAX_VALUE:200_000));}
            cpuEnd=cpu();
            long endBefore=System.nanoTime(),endEpoch=epoch(),endAfter=System.nanoTime();
            long predicted=origin+(endBefore+(endAfter-endBefore)/2-start);
            clockDrift=Math.max(0,Math.abs(endEpoch-predicted)-clockUncertainty-(endAfter-endBefore)/2);
            progress(output,total-1,issued);
            if(raw!=null){long deadline=System.nanoTime()+45*NS;while(raw.pending>0){raw.pump();if(System.nanoTime()>deadline)throw new AssertionError("HTTP drain timeout");LockSupport.parkNanos(100_000);}}
            else CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(45,TimeUnit.SECONDS);
            mark(output.resolve("generation.done"),"done");
            if(!echo) {
                try(var db=LabDriver.database()) {
                    long deadline=System.nanoTime()+90*NS;
                    long accepted=Arrays.stream(statuses).filter(s->s==202).count();
                    while(LabDriver.count(db,run)<accepted) {
                        if(System.nanoTime()>deadline) throw new AssertionError("Completion drain timeout");Thread.sleep(100);
                    }
                }
            }
            // Allow the independent observer to confirm the final commit before stopping it.
            if(observer!=null||inline!=null) {
                long deadline=System.nanoTime()+10*NS;
                long expected=Arrays.stream(statuses).filter(s->s==202).count();
                while(System.nanoTime()<deadline) {
                    Path progress=output.resolve("observed.txt");
                    if(Files.exists(progress)&&Long.parseLong(Files.readString(progress).trim())>=expected) break;
                    if(inlineFailure.get()!=null) throw new IllegalStateException(inlineFailure.get());
                    Thread.sleep(50);
                }
                mark(output.resolve("observer.stop"),"stop");
                if(observer!=null&&!observer.waitFor(20,TimeUnit.SECONDS)) throw new AssertionError("Observer stop timeout");
                if(observer!=null&&observer.exitValue()!=0) throw new AssertionError("Observer failed");
                if(inline!=null) inline.join(20000);
                if(inlineFailure.get()!=null) throw new IllegalStateException(inlineFailure.get());
            }
        } finally {
            if(raw!=null)raw.close();
            mark(output.resolve("observer.stop"),"stop");
            if(observer!=null&&observer.isAlive()) { observer.destroyForcibly();observer.waitFor(); }
            if(inline!=null&&inline.isAlive()) {inline.interrupt();inline.join(5000);}
            publish(output,destination);
        }
        long[] observed=new long[total];
        if(!mode.equals("off")) {
            try(var reader=Files.newBufferedReader(output.resolve("observations.csv"))) {
                reader.readLine(); for(String line;(line=reader.readLine())!=null;) {var p=line.split(",");observed[Integer.parseInt(p[0])]=Long.parseLong(p[1]);}
            }
        }
        long warmNs=(long)warm*NS, endNs=(long)(warm+seconds)*NS;
        int accepted=0,errors=0,attempted=0,measureMissed=0,acksWindow=0,completeWindow=0,observedCount=0;
        var httpTimes=new ArrayList<Double>(); var completionTimes=new ArrayList<Double>();
        var toCallback=new ArrayList<Double>();var callbackToHttp=new ArrayList<Double>();
        int producerWindow=0,knownCallbacks=0,clockOrderingErrors=0;
        boolean sharedMono=java.util.Set.of("same-vm","same-host").contains(System.getenv().getOrDefault("LAB_CLOCK_DOMAIN","unspecified"));
        long lastObserved=endNs;
        try(var writer=Files.newBufferedWriter(output.resolve("attempts.csv"))) {
            writer.write("event_id,index,start_ms,status,ack_ms,committed_observed_ms,producer_ack_ms\n");
            for(int i=0;i<total;i++) {
                if(began[i]==0) {if(i>=rate*warm) measureMissed++;continue;}
                attempted++;if(statuses[i]==202)accepted++;else errors++;
                long beganRelative=began[i]-start,ackRelative=ack[i]-start,observedRelative=observed[i]-(sharedMono?start:origin);
                long producerRelative=producerAck[i]==0?0:producerAck[i]-start;
                if(statuses[i]==202&&producerAck[i]>0) {
                    knownCallbacks++;
                    if(producerRelative>=warmNs&&producerRelative<endNs)producerWindow++;
                    if(producerRelative<beganRelative||producerRelative>ackRelative)clockOrderingErrors++;
                }
                if(ackRelative>=warmNs&&ackRelative<endNs&&statuses[i]==202) acksWindow++;
                if(observed[i]!=0) {observedCount++;lastObserved=Math.max(lastObserved,observedRelative);if(observedRelative>=warmNs&&observedRelative<endNs)completeWindow++;}
                if(beganRelative>=warmNs&&beganRelative<endNs) {
                    httpTimes.add((ack[i]-began[i])/1e6);
                    if(producerAck[i]>0&&statuses[i]==202) {
                        toCallback.add((producerRelative-beganRelative)/1e6);
                        callbackToHttp.add((ackRelative-producerRelative)/1e6);
                    }
                    if(observed[i]!=0)completionTimes.add((observedRelative-beganRelative)/1e6);
                }
                writer.write(ids[i]+","+i+","+(beganRelative-warmNs)/1e6+","+statuses[i]+","+(ackRelative-warmNs)/1e6+","+(observed[i]==0?"":(observedRelative-warmNs)/1e6)+","+(producerAck[i]==0?"":(producerRelative-warmNs)/1e6)+"\n");
                if(!mode.equals("off")&&statuses[i]==202&&observed[i]==0) throw new AssertionError("ACKed ID not observed");
            }
        }
        var summary=props("run",run,"rate",rate,"seconds",seconds,"warm_seconds",warm,"observer_mode",mode,"observer_poll_ms",poll,"http_client",clientKind,
                "measurement_epoch_ms",(origin+warmNs)/1_000_000,"attempted",attempted,"accepted",accepted,"errors",errors,
                "missed_scheduler",missedClock,"missed_inflight",missedSlots,"measurement_missed",measureMissed,
                "measurement_protocol",4,"ack_tps",(double)acksWindow/seconds,"http_202_tps",(double)acksWindow/seconds,
                "producer_ack_tps",echo?"unobserved":(double)producerWindow/seconds,
                "callback_known",knownCallbacks,"callback_coverage",attempted==0?0:(double)knownCallbacks/attempted,
                "callback_timestamp_scope","server-success-callback-shared-monotonic",
                "clock_domain",System.getenv().getOrDefault("LAB_CLOCK_DOMAIN","unspecified"),
                "clock_uncertainty_ms",clockUncertainty/1e6,"clock_drift_bound_ms",clockDrift/1e6,"clock_ordering_errors",clockOrderingErrors,
                "unique_completion_tps",mode.equals("off")?"unobserved":(double)completeWindow/seconds,
                "observed",observedCount,"drain_ms",mode.equals("off")?"unobserved":(lastObserved-endNs)/1e6,
                "driver_slots",driverSlots,"generator_cpu_seconds",(cpuEnd-cpuStart)/1e9,"generator_heap_mib",ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed()/1048576.0,
                "result_kind",echo?"http-ceiling":"kafka-postgresql");
        for(double q:new double[]{.5,.95,.99}) {
            if(!toCallback.isEmpty()) {
                summary.setProperty("to_producer_callback_p"+(int)(q*100)+"_ms",""+LabDriver.percentile(toCallback,q));
                summary.setProperty("callback_to_http_202_p"+(int)(q*100)+"_ms",""+LabDriver.percentile(callbackToHttp,q));
            }
            summary.setProperty("http_p"+(int)(q*100)+"_ms",""+LabDriver.percentile(httpTimes,q));
            if(!mode.equals("off"))summary.setProperty("completion_p"+(int)(q*100)+"_ms",""+LabDriver.percentile(completionTimes,q));
        }
        if(!echo) { reconcile(run,ids,began,statuses);summary.setProperty("lag_after_drain",""+LabDriver.lag()); }
        properties(output.resolve("summary.properties"),summary);
        summary.store(System.out,"steady stream result");
        publish(output,destination);
    }
    static void reconcile(UUID run,UUID[] ids,long[] began,int[] statuses) throws Exception {
        var expected=new HashMap<UUID,Integer>();for(int i=0;i<ids.length;i++) if(began[i]!=0)expected.put(ids[i],i);
        var found=new HashSet<UUID>();
        try(var db=LabDriver.database();var ps=db.prepareStatement("SELECT p.event_id,p.payload,p.digest,h.digest FROM processing.events p FULL JOIN history.completions h USING(run_id,event_id) WHERE COALESCE(p.run_id,h.run_id)=?")) {
            ps.setObject(1,run);try(var rs=ps.executeQuery()) {while(rs.next()) {
                UUID id=rs.getObject(1,UUID.class);Integer index=expected.get(id);
                if(index==null||!Arrays.equals(CORPUS[index%CORPUS_SIZE],rs.getBytes(2))||!Arrays.equals(EventKey.digest(rs.getBytes(2)),rs.getBytes(3))||!Arrays.equals(rs.getBytes(3),rs.getBytes(4)))throw new AssertionError("Reconciliation failed");
                found.add(id);
            }}
        }
        for(int i=0;i<ids.length;i++) if(began[i]!=0&&statuses[i]==202&&!found.contains(ids[i]))throw new AssertionError("ACKed ID missing");
        System.out.println("PASS synthetic original/completion digests; unique="+found.size());
    }
    public static void observe(UUID run,int total,Path output,String query,int interval) throws Exception {
        var index=new HashMap<UUID,Integer>();for(int i=0;i<total;i++)index.put(LabDriver.id(i),i);
        var seen=new BitSet(total);var pending=new LinkedHashMap<UUID,Integer>();int next=0;
        var times=new ArrayList<Double>();long rows=0,probed=0,cpuStart=cpu(),started=System.nanoTime();
        long origin=epoch(),clock=System.nanoTime();
        var bean=ManagementFactory.getThreadMXBean();long threadStart=bean.getCurrentThreadCpuTime();
        try(var db=LabDriver.database();var writer=Files.newBufferedWriter(output.resolve("observations.csv"))) {
            // Prime connection/statement setup before reporting ready.
            try(var ps=db.prepareStatement("SELECT event_id FROM history.completions WHERE run_id=? AND event_id=ANY(?)")) {
                ps.setObject(1,run);ps.setArray(2,db.createArrayOf("uuid",new UUID[]{LabDriver.id(0)}));ps.executeQuery().close();
            }
            boolean sharedMono=java.util.Set.of("same-vm","same-host").contains(System.getenv().getOrDefault("LAB_CLOCK_DOMAIN","unspecified"));
            writer.write(sharedMono?"index,observed_monotonic_ns\n":"index,observed_epoch_ns\n");writer.flush();
            mark(output.resolve("observer.ready"),""+ProcessHandle.current().pid());
            while(!Files.exists(output.resolve("observer.stop"))) {
                Path sent=output.resolve("sent.txt");
                if(!Files.exists(sent)) {Thread.sleep(interval);continue;}
                Progress progress=Progress.parse(Files.readString(sent));int high=progress.high();
                if(high>=total)throw new IllegalStateException("Progress exceeds experiment size");
                progress.issuedFrom(next).filter(i -> !seen.get(i)).forEach(i -> pending.put(LabDriver.id(i),i));
                next=Math.max(next,high+1);
                if(!pending.isEmpty()||query.equals("all")) {
                    UUID[] keys=pending.keySet().toArray(UUID[]::new);probed+=query.equals("all")?high+1:keys.length;
                    long began=System.nanoTime();
                    String sql="SELECT event_id FROM history.completions WHERE run_id=?"+(query.equals("pending")?" AND event_id=ANY(?)":"");
                    try(var ps=db.prepareStatement(sql)) {
                        ps.setObject(1,run);if(query.equals("pending"))ps.setArray(2,db.createArrayOf("uuid",keys));
                        try(var rs=ps.executeQuery()) {
                            long now=System.nanoTime();long observed=sharedMono?now:origin+now-clock;
                            while(rs.next()) {
                                rows++;UUID id=rs.getObject(1,UUID.class);Integer i=index.get(id);
                                if(i!=null&&!seen.get(i)) {seen.set(i);pending.remove(id);writer.write(i+","+observed+"\n");}
                            }
                        }
                    }
                    times.add((System.nanoTime()-began)/1e6);writer.flush();mark(output.resolve("observed.txt"),""+seen.cardinality());
                }
                Thread.sleep(interval);
            }
        }
        properties(output.resolve("observer.properties"),props("pid",ProcessHandle.current().pid(),"query",query,"poll_ms",interval,
                "queries",times.size(),"rows_read",rows,"ids_probed",probed,"unique_observed",seen.cardinality(),
                "query_total_ms",times.stream().mapToDouble(Double::doubleValue).sum(),"query_p95_ms",LabDriver.percentile(times,.95),
                "observer_process_cpu_seconds",(cpu()-cpuStart)/1e9,"observer_thread_cpu_seconds",(bean.getCurrentThreadCpuTime()-threadStart)/1e9,
                "elapsed_seconds",(System.nanoTime()-started)/1e9,"heap_mib",ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed()/1048576.0));
    }
}
