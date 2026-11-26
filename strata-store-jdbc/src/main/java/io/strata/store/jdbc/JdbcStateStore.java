package io.strata.store.jdbc;

import com.typesafe.config.Config;
import io.strata.StrataException;
import io.strata.EntityTypeNames;
import io.strata.StrataSettings;
import io.strata.spi.StaleRevisionException;
import io.strata.spi.StateStore;
import io.strata.spi.StateStoreProvider;
import io.strata.spi.Commit;
import io.strata.spi.Pending;
import io.strata.spi.Timer;
import io.strata.spi.StoredEntry;
import io.strata.spi.StoredState;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

/**
 * strata.store.kind = "jdbc". One row per entity with an optimistic revision column, so a
 * stale owner can never overwrite newer state (it gets {@link StaleRevisionException}).
 * Blocking JDBC runs on the configured store executor (virtual threads by default).
 * Connections come from a HikariCP pool sized by {@code strata.store.jdbc.pool}.
 */
public final class JdbcStateStore implements StateStore {
    private final String url, table, journal, results, timersTable, leasesTable, historyTable;
    private final int historyKeep;
    private final int maxKeyLength;
    private final com.zaxxer.hikari.HikariDataSource pool;
    private final int timeoutSeconds, maxIdLength;
    private final long maxStateBytes;
    private final Executor io;

    private static String identifier(Config c, String key) {
        String v = c.getString(key);
        if (!v.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")) throw new IllegalArgumentException("strata.store.jdbc." + key + " must be a plain SQL identifier: " + v);
        return v;
    }

    JdbcStateStore(Config c, int maxIdLength, int maxKeyLength, Executor io) {
        this(c, maxIdLength, maxKeyLength, 0, io);
    }

    /** @param historyKeep past versions per entity to keep (strata.store.history.keep); 0 keeps none */
    JdbcStateStore(Config c, int maxIdLength, int maxKeyLength, int historyKeep, Executor io) {
        if (historyKeep < 0) throw new IllegalArgumentException("strata.store.history.keep can't be negative: " + historyKeep);
        this.historyKeep = historyKeep;
        this.historyTable = identifier(c, "history-table");
        this.maxIdLength = maxIdLength;
        this.maxStateBytes = c.getBytes("max-state-bytes");
        this.url = c.getString("url");
        this.table = identifier(c, "table");
        this.journal = identifier(c, "journal-table");
        this.results = identifier(c, "results-table");
        this.timersTable = identifier(c, "timers-table");
        this.leasesTable = identifier(c, "leases-table");
        this.maxKeyLength = maxKeyLength;
        this.timeoutSeconds = (int) Math.max(1, c.getDuration("statement-timeout").toSeconds());
        this.io = io;
        var hc = new com.zaxxer.hikari.HikariConfig();
        hc.setJdbcUrl(url);
        hc.setUsername(c.getString("user"));
        hc.setPassword(c.getString("password"));
        hc.setPoolName("strata-jdbc");
        hc.setMaximumPoolSize(c.getInt("pool.max-size"));
        hc.setMinimumIdle(c.getInt("pool.min-idle"));
        hc.setConnectionTimeout(c.getDuration("pool.connection-timeout").toMillis());
        hc.setIdleTimeout(c.getDuration("pool.idle-timeout").toMillis());
        hc.setMaxLifetime(c.getDuration("pool.max-lifetime").toMillis());
        hc.setInitializationFailTimeout(c.getDuration("pool.initialization-timeout").toMillis());
        this.pool = new com.zaxxer.hikari.HikariDataSource(hc);
        try {
            if (c.getBoolean("create-schema")) createSchema();
        } catch (RuntimeException e) {
            pool.close();
            throw e;
        }
    }

    private Connection connect() throws SQLException {
        return pool.getConnection();
    }

    @Override
    public void close() {
        pool.close();
    }

    private void createSchema() {
        String keyCols = "entity_type VARCHAR(" + EntityTypeNames.MAX_LENGTH + ") NOT NULL, entity_id VARCHAR(" + maxIdLength + ") NOT NULL, ";
        create(table, c -> "CREATE TABLE IF NOT EXISTS " + table + " (" + keyCols
                + "revision BIGINT NOT NULL, state " + blobType(c) + " NOT NULL, updated_at TIMESTAMP NOT NULL, "
                + "PRIMARY KEY (entity_type, entity_id))");
        // seq 0 is the invocation's header (command, argument, key); 1.. are its service calls.
        create(journal, c -> "CREATE TABLE IF NOT EXISTS " + journal + " (" + keyCols
                + "invocation_id VARCHAR(64) NOT NULL, seq INT NOT NULL, payload " + blobType(c) + " NOT NULL, created_at TIMESTAMP NOT NULL, "
                + "PRIMARY KEY (entity_type, entity_id, seq))");
        create(results, c -> "CREATE TABLE IF NOT EXISTS " + results + " (" + keyCols
                + "idem_key VARCHAR(" + maxKeyLength + ") NOT NULL, outcome " + blobType(c) + " NOT NULL, completed_at TIMESTAMP NOT NULL, "
                + "PRIMARY KEY (entity_type, entity_id, idem_key))");
        create(timersTable, c -> "CREATE TABLE IF NOT EXISTS " + timersTable + " (timer_id VARCHAR(128) NOT NULL PRIMARY KEY, " + keyCols
                + "command VARCHAR(256) NOT NULL, arg " + blobType(c) + ", due_at TIMESTAMP NOT NULL, "
                + "claimed_by VARCHAR(256), claimed_until TIMESTAMP, created_at TIMESTAMP NOT NULL)");
        create(leasesTable, c -> "CREATE TABLE IF NOT EXISTS " + leasesTable
                + " (name VARCHAR(256) NOT NULL PRIMARY KEY, owner VARCHAR(512) NOT NULL, expires_at TIMESTAMP NOT NULL)");
        if (historyKeep > 0) {
            create(historyTable, c -> "CREATE TABLE IF NOT EXISTS " + historyTable + " (" + keyCols
                    + "revision BIGINT NOT NULL, state " + blobType(c) + " NOT NULL, command VARCHAR(256), committed_at TIMESTAMP NOT NULL, "
                    + "PRIMARY KEY (entity_type, entity_id, revision))");
        }
    }

    private interface Ddl { String sql(Connection c) throws SQLException; }

    private void create(String name, Ddl ddl) {
        try (Connection c = connect(); var st = c.createStatement()) {
            st.setQueryTimeout(timeoutSeconds);
            st.execute(ddl.sql(c));
        } catch (SQLException e) {
            // Several nodes starting together may race to create it (PostgreSQL's IF NOT EXISTS
            // isn't safe against that); if it exists now, another node won.
            if (tableExists(name)) return;
            throw new StrataException("Can't create table " + name + " at " + url, e);
        }
    }

    private boolean tableExists(String table) {
        try (Connection c = connect(); var st = c.createStatement()) {
            st.setQueryTimeout(timeoutSeconds);
            st.executeQuery("SELECT 1 FROM " + table + " WHERE 1 = 0").close();
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    private String blobType(Connection c) throws SQLException {
        return c.getMetaData().getDatabaseProductName().toLowerCase().contains("postgres") ? "BYTEA" : "VARBINARY(" + maxStateBytes + ")";
    }

    @Override
    public CompletionStage<Optional<StoredState>> load(String type, String id) {
        return CompletableFuture.supplyAsync(() -> {
            try (Connection c = connect();
                 PreparedStatement ps = c.prepareStatement("SELECT revision, state FROM " + table + " WHERE entity_type = ? AND entity_id = ?")) {
                ps.setQueryTimeout(timeoutSeconds);
                ps.setString(1, type);
                ps.setString(2, id);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? Optional.of(new StoredState(rs.getLong(1), rs.getBytes(2))) : Optional.empty();
                }
            } catch (SQLException e) {
                throw new StrataException("Can't load " + type + "/" + id, e);
            }
        }, io);
    }

    @Override
    public CompletionStage<Long> save(String type, String id, long expectedRevision, byte[] state) {
        return CompletableFuture.supplyAsync(() -> {
            Timestamp now = Timestamp.from(Instant.now());
            try (Connection c = connect()) {
                int rows;
                if (expectedRevision == 0) {
                    try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + table
                            + " (entity_type, entity_id, revision, state, updated_at) VALUES (?, ?, 1, ?, ?)")) {
                        ps.setQueryTimeout(timeoutSeconds);
                        ps.setString(1, type);
                        ps.setString(2, id);
                        ps.setBytes(3, state);
                        ps.setTimestamp(4, now);
                        rows = ps.executeUpdate();
                    } catch (SQLException duplicate) {
                        if (isDuplicateKey(duplicate)) throw new StaleRevisionException(type, id, expectedRevision);
                        throw duplicate;
                    }
                } else {
                    try (PreparedStatement ps = c.prepareStatement("UPDATE " + table
                            + " SET revision = revision + 1, state = ?, updated_at = ? WHERE entity_type = ? AND entity_id = ? AND revision = ?")) {
                        ps.setQueryTimeout(timeoutSeconds);
                        ps.setBytes(1, state);
                        ps.setTimestamp(2, now);
                        ps.setString(3, type);
                        ps.setString(4, id);
                        ps.setLong(5, expectedRevision);
                        rows = ps.executeUpdate();
                    }
                }
                if (rows != 1) throw new StaleRevisionException(type, id, expectedRevision);
                return expectedRevision + 1;
            } catch (SQLException e) {
                throw new StrataException("Can't save " + type + "/" + id, e);
            }
        }, io);
    }

    // ---- durable invocations and idempotency keys ----------------------------------------------

    private interface Work<T> { T run(Connection c) throws SQLException; }

    private <T> CompletionStage<T> async(String what, Work<T> work) {
        return CompletableFuture.supplyAsync(() -> {
            try (Connection c = connect()) {
                return work.run(c);
            } catch (SQLException e) {
                throw new StrataException("Can't " + what, e);
            }
        }, io);
    }

    /** Adds this version to the history and drops versions older than the newest {@code historyKeep}. */
    private void keepVersion(Connection c, String type, String id, long revision, Commit cm, Timestamp now) throws SQLException {
        try (var ps = c.prepareStatement("INSERT INTO " + historyTable + " (entity_type, entity_id, revision, state, command, committed_at) VALUES (?, ?, ?, ?, ?, ?)")) {
            ps.setQueryTimeout(timeoutSeconds);
            ps.setString(1, type);
            ps.setString(2, id);
            ps.setLong(3, revision);
            ps.setBytes(4, cm.state());
            if (cm.command() == null) ps.setNull(5, java.sql.Types.VARCHAR); else ps.setString(5, cm.command());
            ps.setTimestamp(6, now);
            ps.executeUpdate();
        }
        try (var ps = prepare(c, "DELETE FROM " + historyTable + " WHERE entity_type = ? AND entity_id = ? AND revision <= ?", type, id, revision - historyKeep)) {
            ps.executeUpdate();
        }
    }

    @Override public int historyKept() { return historyKeep; }

    @Override
    public CompletionStage<List<io.strata.spi.HistoryEntry>> history(String type, String id, int limit) {
        if (historyKeep == 0 || limit <= 0) return CompletableFuture.completedFuture(List.of());
        return async("read history of " + type + "/" + id, c -> {
            try (var ps = prepare(c, "SELECT revision, committed_at, command, state FROM " + historyTable
                    + " WHERE entity_type = ? AND entity_id = ? ORDER BY revision DESC", type, id)) {
                ps.setMaxRows(limit);
                try (ResultSet rs = ps.executeQuery()) {
                    List<io.strata.spi.HistoryEntry> out = new ArrayList<>();
                    while (rs.next()) out.add(new io.strata.spi.HistoryEntry(rs.getLong(1), rs.getTimestamp(2).toInstant(), rs.getString(3), rs.getBytes(4)));
                    return out;
                }
            }
        });
    }

    private PreparedStatement prepare(Connection c, String sql, Object... args) throws SQLException {
        PreparedStatement ps = c.prepareStatement(sql);
        ps.setQueryTimeout(timeoutSeconds);
        for (int i = 0; i < args.length; i++) {
            Object a = args[i];
            if (a instanceof byte[] b) ps.setBytes(i + 1, b);
            else if (a instanceof Timestamp t) ps.setTimestamp(i + 1, t);
            else ps.setObject(i + 1, a);
        }
        return ps;
    }

    @Override
    public CompletionStage<Void> begin(String type, String id, String invocationId, byte[] header) {
        return async("record an invocation of " + type + "/" + id, c -> {
            c.setAutoCommit(false);
            try (var del = prepare(c, "DELETE FROM " + journal + " WHERE entity_type = ? AND entity_id = ?", type, id);
                 var ins = prepare(c, "INSERT INTO " + journal + " (entity_type, entity_id, invocation_id, seq, payload, created_at) VALUES (?, ?, ?, 0, ?, ?)",
                         type, id, invocationId, header, Timestamp.from(Instant.now()))) {
                del.executeUpdate();
                ins.executeUpdate();
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
            return null;
        });
    }

    @Override
    public CompletionStage<Void> record(String type, String id, String invocationId, int seq, byte[] entry) {
        return async("record a service call of " + type + "/" + id, c -> {
            // Only the invocation that owns the journal may append (a stale node's writes fail).
            c.setAutoCommit(false);
            try {
                try (var ps = prepare(c, "SELECT invocation_id FROM " + journal + " WHERE entity_type = ? AND entity_id = ? AND seq = 0 FOR UPDATE", type, id);
                     ResultSet rs = ps.executeQuery()) {
                    if (!rs.next() || !invocationId.equals(rs.getString(1))) throw new StaleRevisionException(type, id, -1);
                }
                try (var ps = prepare(c, "INSERT INTO " + journal + " (entity_type, entity_id, invocation_id, seq, payload, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                        type, id, invocationId, seq, entry, Timestamp.from(Instant.now()))) {
                    ps.executeUpdate();
                }
                c.commit();
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            }
            return null;
        });
    }

    @Override
    public CompletionStage<Optional<Pending>> pending(String type, String id) {
        return async("read the unfinished invocation of " + type + "/" + id, c -> {
            try (var ps = prepare(c, "SELECT invocation_id, seq, payload FROM " + journal + " WHERE entity_type = ? AND entity_id = ? ORDER BY seq", type, id);
                 ResultSet rs = ps.executeQuery()) {
                String invocation = null;
                byte[] header = null;
                List<byte[]> entries = new ArrayList<>();
                while (rs.next()) {
                    if (rs.getInt(2) == 0) { invocation = rs.getString(1); header = rs.getBytes(3); }
                    else entries.add(rs.getBytes(3));
                }
                return invocation == null ? Optional.<Pending>empty() : Optional.of(new Pending(invocation, header, entries));
            }
        });
    }

    @Override
    public CompletionStage<Optional<byte[]>> completed(String type, String id, String key) {
        return async("read an idempotency key of " + type + "/" + id, c -> {
            try (var ps = prepare(c, "SELECT outcome FROM " + results + " WHERE entity_type = ? AND entity_id = ? AND idem_key = ?", type, id, key);
                 ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getBytes(1)) : Optional.<byte[]>empty();
            }
        });
    }

    @Override
    public CompletionStage<Long> commit(String type, String id, long expectedRevision, Commit cm) {
        if (cm.plain() && historyKeep == 0) {   // with history, the version goes in the same transaction
            return cm.state() == null ? CompletableFuture.completedFuture(expectedRevision) : save(type, id, expectedRevision, cm.state());
        }
        return async("commit " + type + "/" + id, c -> {
            Timestamp now = Timestamp.from(Instant.now());
            c.setAutoCommit(false);
            try {
                long written = expectedRevision;
                if (cm.state() != null) {
                    int rows;
                    if (expectedRevision == 0) {
                        try (var ps = prepare(c, "INSERT INTO " + table + " (entity_type, entity_id, revision, state, updated_at) VALUES (?, ?, 1, ?, ?)", type, id, cm.state(), now)) {
                            rows = ps.executeUpdate();
                        } catch (SQLException dup) {
                            if (isDuplicateKey(dup)) throw new StaleRevisionException(type, id, expectedRevision);
                            throw dup;
                        }
                    } else {
                        try (var ps = prepare(c, "UPDATE " + table + " SET revision = revision + 1, state = ?, updated_at = ? WHERE entity_type = ? AND entity_id = ? AND revision = ?",
                                cm.state(), now, type, id, expectedRevision)) {
                            rows = ps.executeUpdate();
                        }
                    }
                    if (rows != 1) throw new StaleRevisionException(type, id, expectedRevision);
                    written = expectedRevision + 1;
                    if (historyKeep > 0) keepVersion(c, type, id, written, cm, now);
                } else if (expectedRevision > 0) {
                    // No new state, but still fence: only the current owner may commit.
                    try (var ps = prepare(c, "SELECT revision FROM " + table + " WHERE entity_type = ? AND entity_id = ?", type, id);
                         ResultSet rs = ps.executeQuery()) {
                        if (!rs.next() || rs.getLong(1) != expectedRevision) throw new StaleRevisionException(type, id, expectedRevision);
                    }
                }
                if (cm.invocationId() != null) {
                    try (var ps = prepare(c, "DELETE FROM " + journal + " WHERE entity_type = ? AND entity_id = ? AND invocation_id = ?", type, id, cm.invocationId())) {
                        ps.executeUpdate();
                    }
                }
                if (cm.key() != null) {
                    try (var ps = prepare(c, "INSERT INTO " + results + " (entity_type, entity_id, idem_key, outcome, completed_at) VALUES (?, ?, ?, ?, ?)", type, id, cm.key(), cm.outcome(), now)) {
                        ps.executeUpdate();
                    }
                }
                if (cm.keepAfter() != null && cm.key() != null) {
                    try (var ps = prepare(c, "DELETE FROM " + results + " WHERE entity_type = ? AND entity_id = ? AND completed_at < ?", type, id, Timestamp.from(cm.keepAfter()))) {
                        ps.executeUpdate();
                    }
                }
                for (Timer t : cm.schedule()) insertTimer(c, t, now);
                for (String tid : cm.cancel()) {
                    try (var ps = prepare(c, "DELETE FROM " + timersTable + " WHERE timer_id = ?", tid)) { ps.executeUpdate(); }
                }
                c.commit();
                return written;
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            }
        });
    }

    private void insertTimer(Connection c, Timer t, Timestamp now) throws SQLException {
        try (var ps = c.prepareStatement("INSERT INTO " + timersTable + " (timer_id, entity_type, entity_id, command, arg, due_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)")) {
            ps.setQueryTimeout(timeoutSeconds);
            ps.setString(1, t.id()); ps.setString(2, t.type()); ps.setString(3, t.entityId()); ps.setString(4, t.command());
            ps.setBytes(5, t.arg()); ps.setTimestamp(6, Timestamp.from(t.due())); ps.setTimestamp(7, now);
            ps.executeUpdate();
        }
    }

    // ---- leases ----

    /** The database's clock: leases expire by it, so nodes' clocks don't have to agree. */
    private static Timestamp dbNow(Connection c) throws SQLException {
        try (var st = c.createStatement(); var rs = st.executeQuery("SELECT CURRENT_TIMESTAMP")) {
            rs.next();
            return rs.getTimestamp(1);
        }
    }

    @Override
    public CompletionStage<Boolean> acquireLease(String name, String owner, java.time.Duration ttl) {
        return async("acquire lease " + name, c -> {
            c.setAutoCommit(false);
            try {
                Timestamp now = dbNow(c);
                Timestamp until = Timestamp.from(now.toInstant().plus(ttl));
                boolean got;
                try (var ps = prepare(c, "UPDATE " + leasesTable + " SET owner = ?, expires_at = ? WHERE name = ? AND (owner = ? OR expires_at < ?)",
                        owner, until, name, owner, now)) {
                    got = ps.executeUpdate() == 1;
                }
                if (!got) {
                    try (var ps = prepare(c, "INSERT INTO " + leasesTable + " (name, owner, expires_at) VALUES (?, ?, ?)", name, owner, until)) {
                        got = ps.executeUpdate() == 1;
                    } catch (SQLException taken) {
                        if (!isDuplicateKey(taken)) throw taken;   // someone else holds it
                        c.rollback();
                        return false;
                    }
                }
                c.commit();
                return got;
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            }
        });
    }

    @Override
    public CompletionStage<Optional<String>> leaseHolder(String name) {
        return async("read lease " + name, c -> {
            Timestamp now = dbNow(c);
            try (var ps = prepare(c, "SELECT owner FROM " + leasesTable + " WHERE name = ? AND expires_at >= ?", name, now); ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.<String>empty();
            }
        });
    }

    @Override
    public CompletionStage<Boolean> releaseLease(String name, String owner) {
        return async("release lease " + name, c -> {
            try (var ps = prepare(c, "DELETE FROM " + leasesTable + " WHERE name = ? AND owner = ?", name, owner)) {
                return ps.executeUpdate() == 1;
            }
        });
    }

    // ---- timers ----

    @Override
    public CompletionStage<Void> schedule(Timer timer) {
        return async("schedule a timer for " + timer.type() + "/" + timer.entityId(), c -> {
            insertTimer(c, timer, Timestamp.from(Instant.now()));
            return null;
        });
    }

    @Override
    public CompletionStage<Boolean> cancelTimer(String timerId) {
        return async("cancel timer " + timerId, c -> {
            try (var ps = prepare(c, "DELETE FROM " + timersTable + " WHERE timer_id = ?", timerId)) { return ps.executeUpdate() == 1; }
        });
    }

    @Override
    public CompletionStage<List<Timer>> claimDue(java.util.Collection<String> types, Instant now, int limit, String claimant, Instant claimUntil) {
        if (types.isEmpty()) return CompletableFuture.completedFuture(List.of());
        return async("claim due timers", c -> {
            Timestamp at = Timestamp.from(now);
            String in = String.join(", ", java.util.Collections.nCopies(types.size(), "?"));
            List<Timer> due = new ArrayList<>();
            Object[] args = new Object[types.size() + 2];
            args[0] = at; args[1] = at;
            int i = 2;
            for (String t : types) args[i++] = t;
            try (var ps = prepare(c, "SELECT timer_id, entity_type, entity_id, command, arg, due_at FROM " + timersTable
                    + " WHERE due_at <= ? AND (claimed_until IS NULL OR claimed_until < ?) AND entity_type IN (" + in + ") ORDER BY due_at FETCH FIRST " + Math.max(1, limit) + " ROWS ONLY", args);
                 ResultSet rs = ps.executeQuery()) {
                while (rs.next()) due.add(new Timer(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getBytes(5), rs.getTimestamp(6).toInstant()));
            }
            List<Timer> claimed = new ArrayList<>();
            for (Timer t : due) {
                // Another node may claim the same timer at once: only one UPDATE wins.
                try (var ps = prepare(c, "UPDATE " + timersTable + " SET claimed_by = ?, claimed_until = ? WHERE timer_id = ? AND (claimed_until IS NULL OR claimed_until < ?)",
                        claimant, Timestamp.from(claimUntil), t.id(), at)) {
                    if (ps.executeUpdate() == 1) claimed.add(t);
                }
            }
            return claimed;
        });
    }

    @Override
    public CompletionStage<List<Timer>> timers(String type, String entityId, int limit) {
        return async("list timers", c -> {
            String sql = "SELECT timer_id, entity_type, entity_id, command, arg, due_at FROM " + timersTable + " WHERE entity_type = ?"
                    + (entityId == null ? "" : " AND entity_id = ?") + " ORDER BY due_at FETCH FIRST " + Math.max(1, limit) + " ROWS ONLY";
            try (var ps = entityId == null ? prepare(c, sql, type) : prepare(c, sql, type, entityId); ResultSet rs = ps.executeQuery()) {
                List<Timer> out = new ArrayList<>();
                while (rs.next()) out.add(new Timer(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getBytes(5), rs.getTimestamp(6).toInstant()));
                return out;
            }
        });
    }

    @Override
    public CompletionStage<List<StoredEntry>> list(String type, String afterId, int limit) {
        return CompletableFuture.supplyAsync(() -> {
            String sql = "SELECT entity_id, revision, updated_at FROM " + table + " WHERE entity_type = ?"
                    + (afterId == null ? "" : " AND entity_id > ?") + " ORDER BY entity_id FETCH FIRST " + Math.max(1, limit) + " ROWS ONLY";
            try (Connection c = connect(); PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setQueryTimeout(timeoutSeconds);
                ps.setString(1, type);
                if (afterId != null) ps.setString(2, afterId);
                List<StoredEntry> out = new ArrayList<>();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) out.add(new StoredEntry(rs.getString(1), rs.getLong(2), rs.getTimestamp(3).toInstant()));
                }
                return out;
            } catch (SQLException e) {
                throw new StrataException("Can't list " + type + " entities", e);
            }
        }, io);
    }

    private static boolean isDuplicateKey(SQLException e) {
        String state = e.getSQLState();
        return state != null && state.startsWith("23"); // integrity constraint violation (all databases)
    }

    public static final class Provider implements StateStoreProvider {
        @Override public String kind() { return "jdbc"; }

        @Override
        public StateStore create(StrataSettings settings, Executor io) {
            return new JdbcStateStore(settings.config().getConfig("strata.store.jdbc"), settings.maxIdLength(),
                    settings.config().getInt("strata.durability.max-key-length"), settings.config().getInt("strata.store.history.keep"), io);
        }
    }
}
