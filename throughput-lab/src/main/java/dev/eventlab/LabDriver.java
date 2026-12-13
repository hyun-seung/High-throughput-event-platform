package dev.eventlab;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;

/** Standalone local verification/load tool; never starts the application context. */
public class LabDriver {
    static final String BASE = System.getenv().getOrDefault("LAB_URL", "http://127.0.0.1:38080") + "/runs/";
    static UUID id(int i) { return UUID.nameUUIDFromBytes(("synthetic-" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8)); }
    static byte[] payload(int i) { var body = new byte[1024]; new Random(i).nextBytes(body); return body; }
    static Connection database() throws SQLException {
        return DriverManager.getConnection(System.getenv().getOrDefault("LAB_DB_URL", "jdbc:postgresql://127.0.0.1:35432/eventlab"), "eventlab", System.getenv("LAB_DB_PASSWORD"));
    }
    static HttpRequest request(UUID run, int i, boolean conflict) {
        var body = payload(i); if (conflict) body[0] ^= 1;
        return HttpRequest.newBuilder(URI.create(BASE + run + "/events/" + id(i)))
                .timeout(Duration.ofSeconds(20)).header("Content-Type", "application/octet-stream")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
    }
    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "measure" -> LoadExperiment.run(args);
            case "observe" -> LoadExperiment.observe(UUID.fromString(args[1]), Integer.parseInt(args[2]), Path.of(args[3]), args[4], Integer.parseInt(args[5]));
            case "echo" -> LoadExperiment.echo();
            case "send" -> send(UUID.fromString(args[1]), Integer.parseInt(args[2]), Integer.parseInt(args[3]), Boolean.parseBoolean(args[4]));
            case "check" -> check(UUID.fromString(args[1]), Integer.parseInt(args[2]), Integer.parseInt(args[3]));
            case "load" -> load(Integer.parseInt(args[1]), Integer.parseInt(args[2]), Path.of(args[3]));
            case "lag" -> { System.out.println("lag=" + lag()); }
            case "visibility" -> {
                var run = UUID.fromString(args[1]);
                long committed = topic(run, "lab.ready.v1", "read_committed").size();
                long raw = topic(run, "lab.ready.v1", "read_uncommitted").size();
                if (raw <= committed) throw new AssertionError("No aborted output observed: " + raw + "/" + committed);
                System.out.println("committed=" + committed + " raw=" + raw);
            }
            default -> throw new IllegalArgumentException("send/check/load/lag/visibility");
        }
    }
    static void send(UUID run, int count, int offset, boolean conflict) throws Exception {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
             var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            for (int start = 0; start < count; start += 128) {
                var futures = new ArrayList<CompletableFuture<?>>();
                for (int i = start; i < Math.min(start + 128, count); i++) {
                    int index = i + offset;
                    futures.add(CompletableFuture.runAsync(() -> {
                        for (int retry = 0; retry < 20; retry++) {
                            try {
                                var response = client.send(request(run, index, conflict), HttpResponse.BodyHandlers.discarding());
                                System.out.println("attempt," + run + "," + id(index) + "," + conflict + "," + response.statusCode());
                                if (response.statusCode() == 202) return;
                                if (response.statusCode() != 503 && response.statusCode() != 429)
                                    throw new AssertionError("HTTP " + response.statusCode());
                                Thread.sleep(250);
                            } catch (Exception e) { throw new CompletionException(e); }
                        }
                        throw new AssertionError("Admission retries exhausted");
                    }, executor));
                }
                CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(40, TimeUnit.SECONDS);
            }
        }
        System.out.println("ack=" + count + " run=" + run);
    }
    static void check(UUID run, int expected, int conflicts) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        try (var db = database()) {
            while (count(db, run) != expected || lag() != 0) {
                if (System.nanoTime() > deadline) throw new AssertionError("Drain timeout; completed=" + count(db, run));
                Thread.sleep(300);
            }
            int n = 0;
            try (var ps = db.prepareStatement("SELECT p.event_id,p.digest,p.payload,h.digest FROM processing.events p FULL JOIN history.completions h USING(run_id,event_id) WHERE COALESCE(p.run_id,h.run_id)=?")) {
                ps.setObject(1, run);
                try (var rs = ps.executeQuery()) {
                    var expectedRows = new HashMap<UUID, byte[]>();
                    for (int i = 0; i < expected; i++) expectedRows.put(id(i), payload(i));
                    while (rs.next()) {
                        var body = expectedRows.get(rs.getObject(1, UUID.class));
                        if (body == null || !Arrays.equals(body, rs.getBytes(3))
                                || !Arrays.equals(EventKey.digest(body), rs.getBytes(2))
                                || !Arrays.equals(rs.getBytes(2), rs.getBytes(4))) throw new AssertionError("Missing/changed original or completion");
                        n++;
                    }
                }
            }
            if (n != expected) throw new AssertionError("Unique original count=" + n);
        }
        var conflictRecords = topic(run, "lab.conflict.v1", "read_committed");
        var identities = new HashSet<String>();
        conflictRecords.forEach(r -> identities.add(new String(r.value(), java.nio.charset.StandardCharsets.UTF_8)));
        if (identities.size() != conflicts || conflictRecords.size() != conflicts) throw new AssertionError("Conflicts=" + conflictRecords.size());
        System.out.println("PASS run=" + run + " originals=" + expected + " completions=" + expected + " changed=0 missing=0 conflicts=" + conflicts + " lag=0");
    }
    static int count(Connection db, UUID run) throws SQLException {
        try (var ps = db.prepareStatement("SELECT count(*) FROM history.completions WHERE run_id=?")) {
            ps.setObject(1, run); try (var rs = ps.executeQuery()) { rs.next(); return rs.getInt(1); }
        }
    }
    static Properties kafka() {
        var p = new Properties(); p.put("bootstrap.servers", System.getenv().getOrDefault("LAB_KAFKA_SERVERS", "127.0.0.1:39092")); return p;
    }
    static long lag() throws Exception {
        try (var admin = Admin.create(kafka())) {
            long total = 0;
            for (var pair : Map.of("lab-prepare-v1", "lab.input.v1", "lab-sink-v1", "lab.ready.v1").entrySet()) {
                var offsets = admin.listConsumerGroupOffsets(pair.getKey()).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
                var requests = new HashMap<TopicPartition, OffsetSpec>();
                for (int i = 0; i < 6; i++) requests.put(new TopicPartition(pair.getValue(), i), OffsetSpec.latest());
                var ends = admin.listOffsets(requests).all().get(10, TimeUnit.SECONDS);
                for (var e : ends.entrySet()) total += e.getValue().offset() - offsets.getOrDefault(e.getKey(), new OffsetAndMetadata(0)).offset();
            }
            return total;
        }
    }
    static List<ConsumerRecord<String, byte[]>> topic(UUID run, String name, String isolation) {
        var p = kafka(); p.put("key.deserializer", StringDeserializer.class); p.put("value.deserializer", ByteArrayDeserializer.class);
        p.put("isolation.level", isolation); p.put("enable.auto.commit", false);
        try (var consumer = new KafkaConsumer<String, byte[]>(p)) {
            var partitions = new ArrayList<TopicPartition>(); for (int i = 0; i < 6; i++) partitions.add(new TopicPartition(name, i));
            consumer.assign(partitions); consumer.seekToBeginning(partitions);
            var ends = consumer.endOffsets(partitions);
            var result = new ArrayList<ConsumerRecord<String, byte[]>>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < ends.get(tp))) {
                for (var record : consumer.poll(Duration.ofMillis(200)))
                    if (record.key().startsWith(run + "/")) result.add(record);
                if (System.nanoTime() > deadline) throw new AssertionError("Topic read timeout");
            }
            return result;
        }
    }
    record Attempt(int index, long started, CompletableFuture<Void> future, AtomicInteger status, AtomicLong ack) {}
    static void load(int rate, int seconds, Path output) throws Exception {
        Files.createDirectories(output);
        UUID run = UUID.randomUUID();
        var attempts = new ArrayList<Attempt>();
        // Completion times are first client observations of committed rows, never DB row timestamps.
        var observations = new ConcurrentHashMap<UUID, Long>();
        var done = new AtomicBoolean(); var pollError = new AtomicReference<Throwable>();
        var poller = Thread.ofPlatform().start(() -> {
            try (var db = database(); var ps = db.prepareStatement("SELECT event_id FROM history.completions WHERE run_id=?")) {
                ps.setObject(1, run);
                while (!done.get()) {
                    try (var rs = ps.executeQuery()) {
                        long now = System.nanoTime();
                        while (rs.next()) observations.putIfAbsent(rs.getObject(1, UUID.class), now);
                    }
                    Thread.sleep(50);
                }
            } catch (Throwable e) { pollError.set(e); }
        });
        int missed = 0, schedulerMissed = 0, inflightMissed = 0;
        var slots = new Semaphore(512);
        long start, end, startWall;
        try (var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            UUID warm = UUID.randomUUID();
            for (int i = 0; i < 200; i++) {
                int retries = 0;
                while (client.send(request(warm, i, false), HttpResponse.BodyHandlers.discarding()).statusCode() != 202) {
                    if (++retries > 20) throw new AssertionError("Warmup admission failed");
                    Thread.sleep(100);
                }
            }
            try (var db = database()) {
                long warmDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (count(db, warm) != 200) {
                    if (System.nanoTime() > warmDeadline) throw new AssertionError("Warmup completion timeout");
                    Thread.sleep(50);
                }
            }
            snapshot(client, output, "before");
            startWall = System.currentTimeMillis();
            start = System.nanoTime(); end = start + TimeUnit.SECONDS.toNanos(seconds);
            for (int i = 0; i < rate * seconds; i++) {
                long target = start + (long) i * 1_000_000_000L / rate;
                while (System.nanoTime() < target) LockSupport.parkNanos(target - System.nanoTime());
                if (System.nanoTime() - target > 100_000_000L) { missed++; schedulerMissed++; continue; }
                if (!slots.tryAcquire()) { missed++; inflightMissed++; continue; }
                var status = new AtomicInteger(); var ack = new AtomicLong();
                long began = System.nanoTime();
                CompletableFuture<Void> future;
                try {
                    future = client.sendAsync(request(run, i, false), HttpResponse.BodyHandlers.discarding()).handle((response, error) -> {
                        status.set(error == null ? response.statusCode() : 0); ack.set(System.nanoTime()); slots.release(); return null;
                    });
                } catch (RuntimeException e) { slots.release(); status.set(0); ack.set(System.nanoTime()); future = CompletableFuture.completedFuture(null); }
                attempts.add(new Attempt(i, began, future, status, ack));
            }
            CompletableFuture.allOf(attempts.stream().map(Attempt::future).toArray(CompletableFuture[]::new)).get(45, TimeUnit.SECONDS);
            var acceptedIds = new HashSet<UUID>();
            attempts.stream().filter(a -> a.status().get() == 202).forEach(a -> acceptedIds.add(id(a.index())));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
            while ((!observations.keySet().containsAll(acceptedIds) || lag() != 0)
                    && System.nanoTime() < deadline && pollError.get() == null) Thread.sleep(50);
            if (!observations.keySet().containsAll(acceptedIds)) throw new AssertionError("Accepted IDs missing");
            snapshot(client, output, "after");
        } finally { done.set(true); poller.join(); }
        if (pollError.get() != null) throw new IllegalStateException("Completion observer failed", pollError.get());
        var http = new ArrayList<Double>(); var completed = new ArrayList<Double>();
        long ackWindow = 0, completionWindow = 0, accepted = 0, errors = 0, lastObserved = end;
        try (var writer = Files.newBufferedWriter(output.resolve("attempts.csv"))) {
            writer.write("event_id,start_ms,status,ack_ms,committed_observed_ms\n");
            for (var a : attempts) {
                Long observed = observations.get(id(a.index()));
                writer.write(id(a.index()) + "," + (a.started() - start) / 1e6 + "," + a.status().get() + "," + (a.ack().get() - start) / 1e6 + "," + (observed == null ? "" : (observed - start) / 1e6) + "\n");
                http.add((a.ack().get() - a.started()) / 1e6);
                if (a.status().get() == 202) { accepted++; if (a.ack().get() <= end) ackWindow++; } else errors++;
                if (observed != null) { completed.add((observed - a.started()) / 1e6); lastObserved = Math.max(lastObserved, observed); if (observed <= end) completionWindow++; }
            }
        }
        var stats = new Properties(); stats.setProperty("run", run.toString());
        stats.setProperty("measurement_epoch_ms", "" + startWall);
        stats.setProperty("missed_scheduler", "" + schedulerMissed);
        stats.setProperty("missed_inflight", "" + inflightMissed);
        stats.setProperty("target_rate", "" + rate); stats.setProperty("seconds", "" + seconds);
        stats.setProperty("attempted", "" + attempts.size()); stats.setProperty("generator_missed", "" + missed);
        stats.setProperty("accepted", "" + accepted); stats.setProperty("errors", "" + errors);
        stats.setProperty("ack_tps", "" + (double) ackWindow / seconds);
        stats.setProperty("unique_completion_tps", "" + (double) completionWindow / seconds);
        stats.setProperty("completed", "" + observations.size()); stats.setProperty("drain_ms", "" + (lastObserved - end) / 1e6);
        for (double q : new double[]{.5, .95, .99}) {
            stats.setProperty("http_p" + (int)(q * 100) + "_ms", "" + percentile(http, q));
            stats.setProperty("completion_p" + (int)(q * 100) + "_ms", "" + percentile(completed, q));
        }
        stats.setProperty("lag_after_drain", "" + lag());
        try (var writer = Files.newBufferedWriter(output.resolve("summary.properties"))) { stats.store(writer, "Synthetic 1KiB; observation includes up to poll/query delay"); }
        stats.store(System.out, "load result");
        if (errors == 0 && missed == 0) check(run, attempts.size(), 0);
        else {
            var expected = new HashMap<UUID, byte[]>();
            attempts.forEach(a -> expected.put(id(a.index()), payload(a.index())));
            int rows = 0;
            try (var db = database(); var ps = db.prepareStatement("SELECT p.event_id,p.payload,p.digest,h.digest FROM processing.events p FULL JOIN history.completions h USING(run_id,event_id) WHERE COALESCE(p.run_id,h.run_id)=?")) {
                ps.setObject(1, run);
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) {
                        byte[] body = expected.get(rs.getObject(1, UUID.class));
                        if (body == null || !Arrays.equals(body, rs.getBytes(2))
                                || !Arrays.equals(EventKey.digest(body), rs.getBytes(3))
                                || !Arrays.equals(rs.getBytes(3), rs.getBytes(4))) throw new AssertionError("Load reconciliation failed");
                        rows++;
                    }
                }
            }
            if (rows != observations.size() || lag() != 0) throw new AssertionError("Load drain/reconciliation failed");
            System.out.println("PASS attempted-ID reconciliation rows=" + rows + " accepted=" + accepted);
        }
    }
    static void snapshot(HttpClient client, Path output, String suffix) throws Exception {
        int port = 38080;
        for (String role : List.of("api", "prepare", "sink")) {
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port++ + "/actuator/prometheus")).GET().build();
            Files.writeString(output.resolve(role + "-" + suffix + ".prom"), client.send(request, HttpResponse.BodyHandlers.ofString()).body());
        }
        try (var db = database(); var ps = db.createStatement(); var rs = ps.executeQuery("SELECT wal_bytes FROM pg_stat_wal")) {
            rs.next(); Files.writeString(output.resolve("db-" + suffix + ".txt"), rs.getString(1));
        }
    }

    static double percentile(List<Double> values, double q) {
        if (values.isEmpty()) return Double.NaN;
        values.sort(Double::compare); return values.get(Math.min(values.size() - 1, (int)Math.ceil(values.size() * q) - 1));
    }
}
