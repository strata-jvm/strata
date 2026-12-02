package io.strata.spi;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

/** Where persistent entity state is committed. Implementations must be safe for concurrent use. */
public interface StateStore extends AutoCloseable {
    CompletionStage<Optional<StoredState>> load(String type, String id);

    /**
     * Write {@code state} if the stored revision is still {@code expectedRevision} (0 = not yet
     * stored). Completes with the new revision, or fails with {@link StaleRevisionException}.
     */
    CompletionStage<Long> save(String type, String id, long expectedRevision, byte[] state);

    // ---- durable invocations (entities that use services) and idempotency keys --------------
    // A store that implements these lets Strata resume a command after a crash and answer a
    // repeated request from its stored outcome. Memory and JDBC stores do.

    /** Record that an invocation is starting; {@code header} says what it is (command, argument, key). */
    default CompletionStage<Void> begin(String type, String id, String invocationId, byte[] header) {
        return unsupported("record invocations");
    }

    /** Append the result of the invocation's {@code seq}-th service call (1-based). */
    default CompletionStage<Void> record(String type, String id, String invocationId, int seq, byte[] entry) {
        return unsupported("record invocations");
    }

    /** The entity's unfinished invocation, if a node stopped in the middle of one. */
    default CompletionStage<Optional<Pending>> pending(String type, String id) {
        return java.util.concurrent.CompletableFuture.completedFuture(Optional.empty());
    }

    /** The stored outcome of an earlier request with this idempotency key. */
    default CompletionStage<Optional<byte[]>> completed(String type, String id, String key) {
        return unsupported("keep idempotency keys");
    }

    /**
     * Commit a command in one transaction (see {@link Commit}): the state is written only if the
     * stored revision is still {@code expectedRevision}. Completes with the revision now stored.
     */
    default CompletionStage<Long> commit(String type, String id, long expectedRevision, Commit c) {
        if (c.plain()) {
            return c.state() == null ? java.util.concurrent.CompletableFuture.completedFuture(expectedRevision) : save(type, id, expectedRevision, c.state());
        }
        return unsupported("record invocations, keys or timers");
    }

    // ---- history (strata.store.history.keep) ----

    /** How many past versions per entity this store keeps; 0 when history is off. */
    default int historyKept() { return 0; }

    /** An entity's past versions, newest first, at most {@code limit}. Empty when history is off. */
    default CompletionStage<List<HistoryEntry>> history(String type, String id, int limit) {
        return java.util.concurrent.CompletableFuture.completedFuture(List.of());
    }

    // ---- queries over indexed fields (@Indexed) ----

    /**
     * Keep {@code index}'s values for its type from now on, in the same transaction as each
     * commit, and fill them in for state already stored. Called when a type with indexed fields
     * is registered, before any of its entities runs. Stores that can't query ignore it, and
     * {@link #query} says so.
     */
    default void index(Index index) {}

    /** Stored entities of {@code type} matching {@code q}, in its order. The type must have been {@link #index indexed}. */
    default CompletionStage<List<Found>> query(String type, IndexQuery q) { return unsupported("query indexed fields"); }

    /**
     * Stored entities of an indexed type by the value of one indexed field: the largest groups
     * first (then by value), at most {@code limit}. For management tools.
     */
    default CompletionStage<List<IndexQuery.Group>> countBy(String type, String field, int limit) { return unsupported("query indexed fields"); }

    /** How many entities of {@code type} are stored, or -1 if this store can't count. For management tools. */
    default CompletionStage<Long> count(String type) { return java.util.concurrent.CompletableFuture.completedFuture(-1L); }

    // ---- leases (one holder at a time; used to decide which side of a split cluster stays up) ----

    /**
     * Take or renew lease {@code name} for {@code owner} for {@code ttl}: succeeds if it's free,
     * expired, or already {@code owner}'s. Expiry is judged by the store's clock, so nodes' clocks
     * don't have to agree.
     */
    default CompletionStage<Boolean> acquireLease(String name, String owner, java.time.Duration ttl) { return unsupported("hold leases"); }

    /** Who holds lease {@code name} now (not expired), if anyone. For management tools. */
    default CompletionStage<java.util.Optional<String>> leaseHolder(String name) {
        return java.util.concurrent.CompletableFuture.completedFuture(java.util.Optional.empty());
    }

    /** Give the lease up if {@code owner} holds it; completes with whether it did. */
    default CompletionStage<Boolean> releaseLease(String name, String owner) { return unsupported("hold leases"); }

    // ---- timers -------------------------------------------------------------------------------

    /** Add a timer now (outside any command; inside a command timers go with its commit). */
    default CompletionStage<Void> schedule(Timer timer) { return unsupported("keep timers"); }

    /** Remove a timer; completes with whether it existed. */
    default CompletionStage<Boolean> cancelTimer(String timerId) { return unsupported("keep timers"); }

    /**
     * Claim up to {@code limit} timers of these types that are due at {@code now} and not claimed
     * by a live claim, for {@code claimant} until {@code claimUntil}. A claim that runs out (its
     * node died) can be taken again.
     */
    default CompletionStage<List<Timer>> claimDue(java.util.Collection<String> types, Instant now, int limit, String claimant, Instant claimUntil) {
        return java.util.concurrent.CompletableFuture.completedFuture(List.of());
    }

    /** Timers of a type (and entity, when given), soonest first. */
    default CompletionStage<List<Timer>> timers(String type, String entityId, int limit) {
        return java.util.concurrent.CompletableFuture.completedFuture(List.of());
    }

    private <T> CompletionStage<T> unsupported(String what) {
        return java.util.concurrent.CompletableFuture.failedFuture(new UnsupportedOperationException(
                getClass().getSimpleName() + " can't " + what + "; use strata.store.kind = memory or jdbc"));
    }

    /**
     * Stored entities of a type in id order, after {@code afterId} (null for the start), at most
     * {@code limit}. For management tools; stores that can't list return an empty list.
     */
    default CompletionStage<List<StoredEntry>> list(String type, String afterId, int limit) {
        return java.util.concurrent.CompletableFuture.completedFuture(List.of());
    }

    @Override
    default void close() {}
}
