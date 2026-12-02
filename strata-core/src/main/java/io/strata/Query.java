package io.strata;

import io.strata.spi.Index;
import io.strata.spi.IndexQuery;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * A query over an entity type's indexed fields ({@link io.strata.annotation.Indexed}). It reads
 * the store, not the entities, so it doesn't load or wake them, and it sees every command that
 * has replied.
 *
 * <pre>{@code
 * List<Query.Match<Issue>> open = runtime.query(Issue.class)
 *         .where("organisation", "acme/finance")
 *         .where("status", Issue.Status.OPEN)
 *         .where("due", "<", Instant.now())
 *         .orderBy("due")
 *         .limit(50)
 *         .list().toCompletableFuture().join();
 * }</pre>
 *
 * Conditions all have to hold. Comparisons are {@code = != < <= > >=}, plus {@link #whereIn}.
 * {@code = null} matches fields that are null; other comparisons never match a null field.
 * Results come in the given order, then by id; nulls sort last. Without {@link #limit}, a query
 * returns {@code strata.query.default-limit} entities, and never more than {@code strata.query.max-limit}.
 */
public final class Query<S> {
    /** One entity a query found: its id, revision and state. */
    public record Match<S>(String id, long revision, S state) {}

    private final String type;
    private final Map<String, Index.Kind> fields;
    private final Function<IndexQuery, CompletionStage<List<Match<S>>>> run;
    private final int maxLimit;
    private final List<IndexQuery.Condition> where = new ArrayList<>();
    private String orderBy;
    private boolean descending;
    private int limit;
    private int offset;

    /** For runtimes: a query over {@code fields} of {@code type}, run by {@code run}. */
    public Query(String type, Map<String, Index.Kind> fields, int defaultLimit, int maxLimit,
                 Function<IndexQuery, CompletionStage<List<Match<S>>>> run) {
        this.type = type;
        this.fields = Map.copyOf(fields);
        this.limit = defaultLimit;
        this.maxLimit = maxLimit;
        this.run = run;
    }

    /** {@code field} equals {@code value} (or is null, when {@code value} is null). */
    public Query<S> where(String field, Object value) { return where(field, "=", value); }

    /** {@code field op value}, with op one of {@code = != < <= > >=}. */
    public Query<S> where(String field, String op, Object value) {
        IndexQuery.Op o = switch (op) {
            case "=", "==" -> IndexQuery.Op.EQ;
            case "!=", "<>" -> IndexQuery.Op.NE;
            case "<" -> IndexQuery.Op.LT;
            case "<=" -> IndexQuery.Op.LE;
            case ">" -> IndexQuery.Op.GT;
            case ">=" -> IndexQuery.Op.GE;
            default -> throw new IllegalArgumentException("unknown comparison \"" + op + "\": use = != < <= > >=");
        };
        if (value == null && o != IndexQuery.Op.EQ && o != IndexQuery.Op.NE) {
            throw new IllegalArgumentException(field + " " + op + " null never matches: use = null or != null");
        }
        where.add(new IndexQuery.Condition(field, o, normalize(field, value)));
        return this;
    }

    /** {@code field} equals one of {@code values} (none: nothing matches). */
    public Query<S> whereIn(String field, Collection<?> values) {
        List<Object> vs = new ArrayList<>();
        for (Object v : values) {
            if (v == null) throw new IllegalArgumentException("whereIn(" + field + ") can't contain null: use where(field, null)");
            vs.add(normalize(field, v));
        }
        where.add(new IndexQuery.Condition(field, IndexQuery.Op.IN, List.copyOf(vs)));
        return this;
    }

    /** Smallest first (then by id). */
    public Query<S> orderBy(String field) {
        kind(field);
        orderBy = field;
        descending = false;
        return this;
    }

    /** Largest first (then by id). */
    public Query<S> orderByDescending(String field) {
        orderBy(field);
        descending = true;
        return this;
    }

    /** At most {@code n} results (up to {@code strata.query.max-limit}). */
    public Query<S> limit(int n) {
        if (n < 1 || n > maxLimit) throw new IllegalArgumentException("limit must be 1 to " + maxLimit + " (strata.query.max-limit), not " + n);
        limit = n;
        return this;
    }

    /** Skip the first {@code n} results, for paging. */
    public Query<S> offset(int n) {
        if (n < 0) throw new IllegalArgumentException("offset can't be negative: " + n);
        offset = n;
        return this;
    }

    /** Run it. */
    public CompletionStage<List<Match<S>>> list() {
        return run.apply(new IndexQuery(where, orderBy, descending, limit, offset));
    }

    private Index.Kind kind(String field) {
        Index.Kind k = fields.get(field);
        if (k == null) {
            throw new IllegalArgumentException(type + " has no indexed field \"" + field + "\""
                    + (fields.isEmpty() ? "; mark fields @Indexed to query them" : "; indexed: " + String.join(", ", new java.util.TreeSet<>(fields.keySet()))));
        }
        return k;
    }

    private Object normalize(String field, Object value) {
        Index.Kind k = kind(field);
        try {
            return k.normalize(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(type + "." + field + ": " + e.getMessage(), e);
        }
    }
}
