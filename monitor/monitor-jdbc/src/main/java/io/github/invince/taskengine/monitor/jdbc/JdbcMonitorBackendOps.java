package io.github.invince.taskengine.monitor.jdbc;

import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorEventKind;
import io.github.invince.taskengine.spi.MonitorQuery;
import io.github.invince.taskengine.spi.MonitorSnapshot;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * JDBC {@link MonitorBackendOps} (the v1-style durable monitor): one row per
 * event in {@code iw_monitor_event}, deduped by
 * {@code UNIQUE(queue,task_id,attempt,kind)}.
 *
 * <p>Plain JDBC over any {@link DataSource} — no framework dependency, like
 * the other adapters. Dialect notes: schema uses standard
 * {@code GENERATED ALWAYS AS IDENTITY} (H2/PG/DB2 style); MySQL needs
 * {@code AUTO_INCREMENT} instead (one-line DDL change, see docs/14).
 * {@code record} catches SQLState {@code 23*} (unique violation) as the
 * dedupe signal, which is portable across PG/MySQL/H2/SQLite.
 *
 * <p>Failure policy is the caller's ({@code MonitorLifecycle} swallows), so
 * a monitor DB outage degrades monitoring, never task execution. For
 * high-throughput engines wrap the DataSource or batch at the lifecycle
 * level later; per-event insert is the v1-equivalent baseline.
 */
public final class JdbcMonitorBackendOps implements MonitorBackendOps {

    private final DataSource dataSource;
    private final String table;

    public JdbcMonitorBackendOps(DataSource dataSource) { this(dataSource, "iw_monitor_event"); }

    public JdbcMonitorBackendOps(DataSource dataSource, String table) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.table = Objects.requireNonNull(table, "table");
    }

    /** Runs the bundled {@code schema.sql} (split on ';'). Idempotent only on fresh DBs — check-then-create is the caller's migration concern. */
    public void createSchema() {
        String sql;
        try (InputStream in = getClass().getResourceAsStream("schema.sql")) {
            if (in == null) throw new IllegalStateException("schema.sql not found on classpath");
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("failed to read schema.sql", e);
        }
        try (Connection c = dataSource.getConnection(); Statement st = c.createStatement()) {
            for (String stmt : sql.split(";")) {
                String s = stmt.trim();
                if (s.isEmpty()) continue;
                st.execute(s.replace("iw_monitor_event", table));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("monitor schema creation failed", e);
        }
    }

    @Override
    public void record(MonitorEvent e) {
        String sql = "INSERT INTO " + table
                + " (queue,task_id,fork_id,type_id,attempt,kind,error_type,error_message,occurred_at,started_at,duration_nanos)"
                + " VALUES (?,?,?,?,?,?,?,?,?,?,?)";
        try (Connection c = dataSource.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, e.queue());
            ps.setString(2, e.taskId());
            ps.setString(3, e.forkId());
            ps.setString(4, e.typeId());
            ps.setInt(5, e.attempt());
            ps.setString(6, e.kind().name());
            ps.setString(7, e.errorType());
            ps.setString(8, e.errorMessage());
            ps.setTimestamp(9, Timestamp.from(e.occurredAt()));
            ps.setTimestamp(10, e.startedAt() == null ? null : Timestamp.from(e.startedAt()));
            ps.setLong(11, e.durationNanos());
            ps.executeUpdate();
        } catch (SQLException ex) {
            if (ex.getSQLState() != null && ex.getSQLState().startsWith("23")) return; // dedupe
            throw new IllegalStateException("monitor insert failed task=" + e.taskId() + " kind=" + e.kind(), ex);
        }
    }

    @Override
    public List<MonitorEvent> list(MonitorQuery query) {
        StringBuilder sql = new StringBuilder("SELECT queue,task_id,fork_id,type_id,attempt,kind,error_type,error_message,occurred_at,started_at,duration_nanos FROM " + table + " WHERE 1=1");
        List<Object> params = new ArrayList<>();
        if (query.queue() != null) { sql.append(" AND queue=?"); params.add(query.queue()); }
        if (query.typeId() != null) { sql.append(" AND type_id=?"); params.add(query.typeId()); }
        if (query.kind() != null) { sql.append(" AND kind=?"); params.add(query.kind().name()); }
        if (query.since() != null) { sql.append(" AND occurred_at>=?"); params.add(Timestamp.from(query.since())); }
        sql.append(" ORDER BY occurred_at DESC, id DESC LIMIT ?");
        params.add(query.limit());
        List<MonitorEvent> out = new ArrayList<>();
        try (Connection c = dataSource.getConnection(); PreparedStatement ps = c.prepareStatement(sql.toString())) {
            for (int i = 0; i < params.size(); i++) {
                Object p = params.get(i);
                if (p instanceof String s) ps.setString(i + 1, s);
                else if (p instanceof Timestamp ts) ps.setTimestamp(i + 1, ts);
                else if (p instanceof Integer n) ps.setInt(i + 1, n);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) out.add(row(rs));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("monitor list failed", e);
        }
        return out;
    }

    @Override
    public MonitorSnapshot snapshot(String queue, Instant since) {
        String sql = "SELECT type_id,kind,error_type,duration_nanos FROM " + table
                + " WHERE queue=? AND (? IS NULL OR occurred_at>=?)";
        Map<String, Long> counts = new HashMap<>();
        long terminal = 0, error = 0, total = 0, max = 0, timed = 0;
        try (Connection c = dataSource.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, queue);
            Timestamp ts = since == null ? null : Timestamp.from(since);
            ps.setTimestamp(2, ts);
            ps.setTimestamp(3, ts);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    MonitorEventKind kind = MonitorEventKind.valueOf(rs.getString(2));
                    counts.merge(MonitorSnapshot.key(rs.getString(1), kind), 1L, Long::sum);
                    if (kind.terminal()) {
                        terminal++;
                        long d = rs.getLong(4);
                        if (d >= 0) { total += d; max = Math.max(max, d); timed++; }
                    }
                    if (rs.getString(3) != null && kind.terminal()) error++;
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("monitor snapshot failed queue=" + queue, e);
        }
        return new MonitorSnapshot(queue, since, counts, terminal, timed == 0 ? 0 : total / timed, max, error);
    }

    @Override
    public long purge(String queue, Instant before) {
        String sql = "DELETE FROM " + table + " WHERE queue=? AND occurred_at<?";
        try (Connection c = dataSource.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, queue);
            ps.setTimestamp(2, Timestamp.from(before));
            return ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("monitor purge failed queue=" + queue, e);
        }
    }

    private static MonitorEvent row(ResultSet rs) throws SQLException {
        Timestamp started = rs.getTimestamp(10);
        return new MonitorEvent(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
                rs.getInt(5), MonitorEventKind.valueOf(rs.getString(6)),
                rs.getString(7), rs.getString(8),
                rs.getTimestamp(9).toInstant(),
                started == null ? null : started.toInstant(),
                rs.getLong(11));
    }

    @Override public void close() {}
}
