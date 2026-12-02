package io.strata.pekko;

import com.typesafe.config.ConfigFactory;
import io.strata.Query;
import io.strata.Strata;
import io.strata.StrataException;
import io.strata.StrataRuntime;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Queries over @Indexed fields, through a running node: always current, and across a restart. */
class QueryTest {
    @TempDir Path dir;

    StrataRuntime start(String store) {
        return Strata.start(ConfigFactory.parseMap(Map.of(
                        "strata.pekko.system.pekko.remote.artery.canonical.port", 0,
                        "strata.store.kind", store,
                        "strata.store.jdbc.url", "jdbc:h2:file:" + dir.resolve("db")))
                .withFallback(ConfigFactory.load()).resolve());
    }

    static <T> T await(CompletionStage<T> s) throws Exception { return s.toCompletableFuture().get(30, TimeUnit.SECONDS); }

    static List<String> ids(List<Query.Match<Ticket>> found) { return found.stream().map(Query.Match::id).toList(); }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "jdbc"})
    void aQuerySeesEveryCommandThatHasReplied(String store) throws Exception {
        try (var strata = start(store)) {
            await(TicketClient.of(strata, "t1").open("billing", "refund missing", Duration.ofHours(3)));
            await(TicketClient.of(strata, "t2").open("billing", "double charge", Duration.ofHours(1)));
            await(TicketClient.of(strata, "t3").open("support", "password reset", Duration.ofHours(2)));
            await(TicketClient.of(strata, "t4").open("billing", "invoice address", Duration.ofHours(2)));
            await(TicketClient.of(strata, "t4").close());

            var open = await(strata.query(Ticket.class).where("team", "billing").where("status", Ticket.Status.OPEN).orderBy("due").list());
            assertEquals(List.of("t2", "t1"), ids(open), "soonest first");
            assertEquals("double charge", open.getFirst().state().title(), "with each entity's state");
            assertEquals(Ticket.Status.OPEN, open.getFirst().state().status());

            // A command that has replied is in the next query.
            await(TicketClient.of(strata, "t2").close());
            assertEquals(List.of("t1"), ids(await(strata.query(Ticket.class).where("team", "billing").where("status", Ticket.Status.OPEN).list())));

            assertEquals(List.of("t1", "t3"), ids(await(strata.query(Ticket.class).where("status", "!=", Ticket.Status.CLOSED)
                    .where("due", "<", Instant.now().plus(Duration.ofDays(1))).list())));
            // Due: t2 in 1h, t3 in 2h, t4 in 2h (opened just after t3), t1 in 3h.
            assertEquals(List.of("t1", "t4", "t3", "t2"), ids(await(strata.query(Ticket.class).orderByDescending("due").list())), "latest first");
            assertEquals(List.of("t3"), ids(await(strata.query(Ticket.class).whereIn("team", List.of("support", "sales")).list())));
            assertEquals(List.of("t3", "t4"), ids(await(strata.query(Ticket.class).orderBy("due").offset(1).limit(2).list())), "a page");
        }
    }

    @Test
    void queriesAnswerAfterARestartWithoutLoadingEntities() throws Exception {
        try (var strata = start("jdbc")) {
            for (int i = 0; i < 5; i++) await(TicketClient.of(strata, "r" + i).open(i % 2 == 0 ? "ops" : "dev", "t" + i, Duration.ofMinutes(i)));
        }
        try (var strata = start("jdbc")) {
            assertEquals(List.of("r0", "r2", "r4"), ids(await(strata.query(Ticket.class).where("team", "ops").orderBy("due").list())));
            assertTrue(strata.introspection().observability().live("ticket").isEmpty(), "answered from the store; no entity was loaded");
        }
    }

    @Test
    void mistakesAreNamed() throws Exception {
        try (var strata = start("memory")) {
            var unknown = assertThrows(IllegalArgumentException.class, () -> strata.query(Ticket.class).where("title", "x"));
            assertEquals("ticket has no indexed field \"title\"; indexed: due, status, team", unknown.getMessage());
            var wrongType = assertThrows(IllegalArgumentException.class, () -> strata.query(Ticket.class).where("due", "tomorrow"));
            assertTrue(wrongType.getMessage().contains("ticket.due: String tomorrow isn't a time value"), wrongType.getMessage());
            assertThrows(IllegalArgumentException.class, () -> strata.query(Ticket.class).where("due", "<", null));
            assertThrows(IllegalArgumentException.class, () -> strata.query(Ticket.class).limit(5000));
            var notIndexed = assertThrows(StrataException.class, () -> strata.query(Cart.class));
            assertTrue(notIndexed.getMessage().contains("has no indexed fields"), notIndexed.getMessage());
        }
    }
}
