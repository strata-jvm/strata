package io.strata.store.jdbc;

import com.typesafe.config.ConfigFactory;
import io.strata.Codec;
import io.strata.EntityType;
import io.strata.StrataSettings;
import io.strata.spi.Commit;
import io.strata.spi.Found;
import io.strata.spi.InMemoryStateStore;
import io.strata.spi.Index;
import io.strata.spi.IndexQuery;
import io.strata.spi.IndexQuery.Condition;
import io.strata.spi.IndexQuery.Op;
import io.strata.spi.StateStore;
import io.strata.spi.StateStores;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Queries over indexed fields: the same answers from H2, PostgreSQL (when
 * STRATA_TEST_POSTGRES_URL is set) and the memory store.
 */
class IndexContractTest {
    @TempDir Path dir;
    final String run = "q" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);

    public enum Status { OPEN, CLOSED }

    /** An entity's state, as Jackson stores it. */
    public static class Doc {
        public Status status;
        public String org;
        public Instant due;
        public BigDecimal amount;
        public long count;
        public boolean urgent;
        public LocalDate day;
        public String note;    // not indexed

        public Doc() {}

        Doc(Status status, String org, Instant due, String amount, long count, boolean urgent) {
            this.status = status;
            this.org = org;
            this.due = due;
            this.amount = amount == null ? null : new BigDecimal(amount);
            this.count = count;
            this.urgent = urgent;
            this.day = due == null ? null : LocalDate.ofInstant(due, java.time.ZoneOffset.UTC);
        }
    }

    static final Instant T = Instant.parse("2026-12-01T10:00:00Z");

    StrataSettings settings(String db) {
        Map<String, Object> cfg = new HashMap<>(Map.of(
                "strata.store.kind", db.equals("memory") ? "memory" : "jdbc",
                "strata.store.jdbc.table", run + "_state",
                "strata.store.jdbc.journal-table", run + "_journal",
                "strata.store.jdbc.results-table", run + "_results",
                "strata.store.jdbc.timers-table", run + "_timers",
                "strata.store.jdbc.leases-table", run + "_leases",
                "strata.store.jdbc.history-table", run + "_history",
                "strata.store.jdbc.index-table-prefix", run + "_ix_"));
        if (db.equals("postgres")) {
            String url = System.getenv("STRATA_TEST_POSTGRES_URL");
            Assumptions.assumeTrue(url != null && !url.isBlank(), "set STRATA_TEST_POSTGRES_URL to run against PostgreSQL");
            cfg.put("strata.store.jdbc.url", url);
            cfg.put("strata.store.jdbc.user", System.getenv().getOrDefault("STRATA_TEST_POSTGRES_USER", "postgres"));
            cfg.put("strata.store.jdbc.password", System.getenv().getOrDefault("STRATA_TEST_POSTGRES_PASSWORD", "postgres"));
        } else {
            cfg.put("strata.store.jdbc.url", "jdbc:h2:file:" + dir.resolve("db"));
        }
        return StrataSettings.from(ConfigFactory.parseMap(cfg).withFallback(ConfigFactory.load()));
    }

    interface Body { void run(StateStore store, Codec codec) throws Exception; }

    void withStore(String db, Body body) throws Exception {
        StrataSettings s = settings(db);
        try (ExecutorService io = s.newStoreExecutor(); var store = StateStores.create(s, io)) {
            if (db.equals("memory")) assertInstanceOf(InMemoryStateStore.class, store);
            body.run(store, new Codec(s));
        }
    }

    static EntityType<Doc> type(boolean withAmount) {
        var b = EntityType.builder("doc", Doc.class).initial(Doc::new).query("get", d -> d)
                .index("status", Status.class).index("org", String.class).index("due", Instant.class)
                .index("count", long.class).index("urgent", boolean.class).index("day", LocalDate.class);
        if (withAmount) b.index("amount", BigDecimal.class);
        return b.build();
    }

    static <T> T join(java.util.concurrent.CompletionStage<T> s) { return s.toCompletableFuture().join(); }

    static List<String> ids(List<Found> found) { return found.stream().map(Found::id).toList(); }

    static IndexQuery q(String orderBy, boolean desc, Condition... where) { return new IndexQuery(List.of(where), orderBy, desc, 100, 0); }

    static Condition c(String field, Op op, Object value) { return new Condition(field, op, value); }

    long save(StateStore store, Codec codec, String id, long rev, Doc d) {
        return join(store.commit("doc", id, rev, Commit.state(codec.encode(d))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "h2", "postgres"})
    void queriesFilterSortAndPage(String db) throws Exception {
        withStore(db, (store, codec) -> {
            store.index(Index.of(type(true), codec));
            save(store, codec, "a", 0, new Doc(Status.OPEN, "acme/finance", T.plusSeconds(300), "10.50", 3, true));
            save(store, codec, "b", 0, new Doc(Status.OPEN, "acme/finance", T.plusSeconds(100), "99.99", 1, false));
            long c = save(store, codec, "c", 0, new Doc(Status.CLOSED, "acme/finance", T.plusSeconds(200), "5", 2, false));
            save(store, codec, "d", 0, new Doc(Status.OPEN, "acme/tech", T.plusSeconds(50), "100", 5, true));
            save(store, codec, "e", 0, new Doc(Status.OPEN, "acme/finance", null, null, 4, false));
            join(store.save("doc", "f", 0, codec.encode(new Doc(Status.OPEN, null, T, "1", 0, false))));   // save() indexes too

            assertEquals(List.of("a", "b", "e"), ids(join(store.query("doc", q(null, false, c("org", Op.EQ, "acme/finance"), c("status", Op.EQ, "OPEN"))))));
            assertEquals(List.of("b", "a", "e"), ids(join(store.query("doc", q("due", false, c("org", Op.EQ, "acme/finance"), c("status", Op.EQ, "OPEN"))))),
                    "soonest first, nulls last");
            assertEquals(List.of("a", "b", "e"), ids(join(store.query("doc", q("due", true, c("org", Op.EQ, "acme/finance"), c("status", Op.EQ, "OPEN"))))),
                    "latest first, nulls still last");
            assertEquals(List.of("d", "b"), ids(join(store.query("doc", q("due", false, c("due", Op.LT, T.plusSeconds(200)), c("due", Op.GT, T))))));
            assertEquals(List.of("f", "d", "b"), ids(join(store.query("doc", q("due", false, c("due", Op.LE, T.plusSeconds(100)))))));
            assertEquals(List.of("a", "b", "d", "e"), ids(join(store.query("doc", q(null, false, c("org", Op.IN, List.of("acme/finance", "acme/tech")), c("status", Op.NE, "CLOSED"))))));
            assertEquals(List.of(), ids(join(store.query("doc", q(null, false, c("org", Op.IN, List.of()))))));
            assertEquals(List.of("f"), ids(join(store.query("doc", q(null, false, c("org", Op.EQ, null))))));
            assertEquals(List.of("a", "b", "c", "d", "e"), ids(join(store.query("doc", q(null, false, c("org", Op.NE, null))))));
            assertEquals(List.of("f", "c", "a"), ids(join(store.query("doc", q("amount", false, c("amount", Op.LT, new BigDecimal("11")))))),
                    "decimals compare as numbers, with their fractions");
            assertEquals(List.of("f", "c", "a", "b", "d", "e"), ids(join(store.query("doc", q("amount", false)))), "10.50 < 99.99 < 100, as numbers");
            assertEquals(List.of("a", "d"), ids(join(store.query("doc", q(null, false, c("urgent", Op.EQ, true))))));
            assertEquals(List.of("d", "e", "a"), ids(join(store.query("doc", q("count", true, c("count", Op.GE, 3L))))));
            assertEquals(List.of("c"), ids(join(store.query("doc", q(null, false, c("day", Op.EQ, LocalDate.of(2026, 12, 1)), c("status", Op.EQ, "CLOSED"))))));

            // Pages: stable, by the order then by id.
            assertEquals(List.of("b", "c"), ids(join(store.query("doc", new IndexQuery(List.of(), "count", false, 2, 1)))));
            assertEquals(List.of("e", "d"), ids(join(store.query("doc", new IndexQuery(List.of(), "count", false, 5, 4)))));

            // A found entity comes with its revision and state; a change moves it in or out at once.
            Found found = join(store.query("doc", q(null, false, c("status", Op.EQ, "CLOSED")))).getFirst();
            assertEquals(c, found.revision());
            assertEquals("acme/finance", codec.decode(found.state(), Doc.class).org);
            save(store, codec, "c", c, new Doc(Status.OPEN, "acme/finance", T.plusSeconds(200), "5", 2, false));
            assertEquals(List.of(), ids(join(store.query("doc", q(null, false, c("status", Op.EQ, "CLOSED"))))));

            // A stale writer changes neither the state nor the index: they're one transaction.
            final long stale = c;
            assertThrows(CompletionException.class, () -> save(store, codec, "c", stale, new Doc(Status.CLOSED, "x", null, null, 0, false)));
            assertEquals(List.of(), ids(join(store.query("doc", q(null, false, c("status", Op.EQ, "CLOSED"))))));
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "h2", "postgres"})
    void countsByAnIndexedField(String db) throws Exception {
        withStore(db, (store, codec) -> {
            store.index(Index.of(type(true), codec));
            assertEquals(0L, join(store.count("doc")));
            save(store, codec, "a", 0, new Doc(Status.OPEN, "acme/finance", T, "1", 1, true));
            save(store, codec, "b", 0, new Doc(Status.OPEN, "acme/tech", T, "2", 2, false));
            save(store, codec, "c", 0, new Doc(Status.CLOSED, "acme/finance", T, "3", 3, false));
            save(store, codec, "d", 0, new Doc(Status.OPEN, null, T, "4", 4, false));
            assertEquals(4L, join(store.count("doc")));
            assertEquals(List.of(new IndexQuery.Group("OPEN", 3), new IndexQuery.Group("CLOSED", 1)), join(store.countBy("doc", "status", 10)),
                    "largest first");
            assertEquals(List.of(new IndexQuery.Group("acme/finance", 2), new IndexQuery.Group("acme/tech", 1), new IndexQuery.Group(null, 1)),
                    join(store.countBy("doc", "org", 10)), "ties by value, none last");
            assertEquals(List.of(new IndexQuery.Group(false, 3)), join(store.countBy("doc", "urgent", 1)), "at most limit");
            assertThrows(CompletionException.class, () -> join(store.countBy("doc", "note", 10)), "not indexed");
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "h2", "postgres"})
    void stateOfAnOlderShapeIsIndexedAfterItsMigration(String db) throws Exception {
        withStore(db, (store, codec) -> {
            // Version 1 called the field "team"; version 2 calls it "org".
            join(store.commit("doc", "old", 0, Commit.state("{\"team\":\"acme/finance\",\"status\":\"OPEN\"}".getBytes())));
            var v2 = EntityType.builder("doc", Doc.class).initial(Doc::new).query("get", d -> d)
                    .version(2).migrate(1, m -> { m.put("org", m.remove("team")); return m; })
                    .index("org", String.class).index("status", Status.class).build();
            store.index(Index.of(v2, codec));
            assertEquals(List.of("old"), ids(join(store.query("doc", q(null, false, c("org", Op.EQ, "acme/finance"))))));
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "h2", "postgres"})
    void indexingFillsInStateStoredBefore(String db) throws Exception {
        withStore(db, (store, codec) -> {
            // Stored before the type had indexed fields.
            for (int i = 0; i < 1203; i++) {
                save(store, codec, String.format("n%04d", i), 0, new Doc(i % 3 == 0 ? Status.CLOSED : Status.OPEN, "acme", T.plusSeconds(i), "1", i, false));
            }
            store.index(Index.of(type(false), codec));
            assertEquals(401, join(store.query("doc", new IndexQuery(List.of(c("status", Op.EQ, "CLOSED")), null, false, 1000, 0))).size()
                    + join(store.query("doc", new IndexQuery(List.of(c("status", Op.EQ, "CLOSED")), null, false, 1000, 1000))).size(),
                    "every stored entity, across rebuild pages");

            // A field indexed later is filled in too (a new column on a store that keeps them).
            store.index(Index.of(type(true), codec));
            assertEquals(List.of("n0000", "n0001"), ids(join(store.query("doc", new IndexQuery(List.of(c("amount", Op.EQ, new BigDecimal("1"))), null, false, 2, 0)))));
        });
    }
}
