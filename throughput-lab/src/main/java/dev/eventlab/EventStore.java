package dev.eventlab;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Profile;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import java.util.*;

@Component
@Profile({"prepare", "sink"})
class EventStore {
    record Row(EventKey key, byte[] digest, byte[] payload) {}
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final MeterRegistry meters;
    private final String writeMode;
    EventStore(JdbcTemplate jdbc, TransactionTemplate transaction, MeterRegistry meters,
               @Value("${lab.db-write:jdbc}") String writeMode) {
        this.jdbc = jdbc; this.transaction = transaction; this.meters = meters;
        if (!Set.of("jdbc", "unnest").contains(writeMode)) throw new IllegalArgumentException("Invalid DB write mode");
        this.writeMode = writeMode;
    }

    Map<EventKey, byte[]> save(List<Row> rows, boolean originals) {
        long start = System.nanoTime();
        String table = originals ? "processing.events" : "history.completions";
        // Preserve the first payload in input order, including duplicates in the same poll.
        var unique = new LinkedHashMap<EventKey, Row>();
        rows.forEach(row -> unique.putIfAbsent(row.key(), row));
        long[] committedBoundary = new long[1];
        var result = transaction.execute(status -> {
            long insertStarted = System.nanoTime();
            if (writeMode.equals("unnest")) {
                insertArrays(table, new ArrayList<>(unique.values()), originals);
            } else {
            String sql = "INSERT INTO " + table + " (run_id,event_id,digest" + (originals ? ",payload" : "")
                    + ") VALUES (?,?,?" + (originals ? ",?" : "") + ") ON CONFLICT DO NOTHING";
            jdbc.batchUpdate(sql, unique.values(), 250, (ps, row) -> {
                ps.setObject(1, row.key().run()); ps.setObject(2, row.key().event());
                ps.setBytes(3, row.digest());
                if (originals) ps.setBytes(4, row.payload());
            });
            }
            meters.timer("lab.db.insert", "stage", originals ? "prepare" : "sink")
                    .record(System.nanoTime() - insertStarted, java.util.concurrent.TimeUnit.NANOSECONDS);
            long compareStarted = System.nanoTime();
            var stored = new HashMap<EventKey, byte[]>();
            // One bounded SELECT per run in the batch, rather than a DB round trip per event.
            var byRun = new LinkedHashMap<UUID, List<UUID>>();
            unique.keySet().forEach(key -> byRun.computeIfAbsent(key.run(), k -> new ArrayList<>()).add(key.event()));
            byRun.forEach((run, ids) -> jdbc.query(connection -> {
                var ps = connection.prepareStatement("SELECT event_id,digest FROM " + table
                        + " WHERE run_id=? AND event_id=ANY(?)");
                ps.setObject(1, run);
                ps.setArray(2, connection.createArrayOf("uuid", ids.toArray()));
                return ps;
            }, (org.springframework.jdbc.core.RowCallbackHandler) rs -> stored.put(
                    new EventKey(run, rs.getObject(1, UUID.class)), rs.getBytes(2))));
            for (Row row : rows) {
                byte[] digest = stored.get(row.key());
                if (digest == null) throw new IllegalStateException("Missing saved row");
                if (!originals && !Arrays.equals(digest, row.digest()))
                    throw new IllegalStateException("Completion digest conflict: " + row.key());
            }
            meters.timer("lab.db.compare", "stage", originals ? "prepare" : "sink")
                    .record(System.nanoTime() - compareStarted, java.util.concurrent.TimeUnit.NANOSECONDS);
            committedBoundary[0] = System.nanoTime();
            return stored;
        });
        // Includes JDBC commit and transaction-manager cleanup, not just server fsync.
        meters.timer("lab.db.commit.boundary", "stage", originals ? "prepare" : "sink")
                .record(System.nanoTime() - committedBoundary[0], java.util.concurrent.TimeUnit.NANOSECONDS);
        meters.timer("lab.db.batch", "stage", originals ? "prepare" : "sink")
                .record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
        return result;
    }

    private void insertArrays(String table, List<Row> rows, boolean originals) {
        UUID[] runs = rows.stream().map(row -> row.key().run()).toArray(UUID[]::new);
        UUID[] ids = rows.stream().map(row -> row.key().event()).toArray(UUID[]::new);
        byte[][] digests = rows.stream().map(Row::digest).toArray(byte[][]::new);
        byte[][] payloads = originals ? rows.stream().map(Row::payload).toArray(byte[][]::new) : null;
        jdbc.execute((org.springframework.jdbc.core.ConnectionCallback<Integer>) connection -> {
            String sql = "INSERT INTO " + table + " (run_id,event_id,digest" + (originals ? ",payload" : "")
                    + ") SELECT * FROM unnest(?::uuid[],?::uuid[],?::bytea[]" + (originals ? ",?::bytea[]" : "")
                    + ") ON CONFLICT DO NOTHING";
            var arrays = new ArrayList<java.sql.Array>();
            try (var ps = connection.prepareStatement(sql)) {
                arrays.add(connection.createArrayOf("uuid", runs));
                arrays.add(connection.createArrayOf("uuid", ids));
                arrays.add(connection.createArrayOf("bytea", digests));
                if (originals) arrays.add(connection.createArrayOf("bytea", payloads));
                for (int i = 0; i < arrays.size(); i++) ps.setArray(i + 1, arrays.get(i));
                return ps.executeUpdate();
            } finally {
                for (var array : arrays) array.free();
            }
        });
    }
}
