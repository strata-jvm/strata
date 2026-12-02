package io.strata.spi;

import java.util.List;

/**
 * A query over one entity type's indexed fields, for {@link StateStore#query}: conditions (all
 * must hold), an order (then by id, so pages are stable), and a page. Values are already
 * {@link Index.Kind#normalize normalized}; IN takes a list.
 *
 * Null values: {@code = null} matches fields that are null, {@code != null} those that aren't;
 * other comparisons never match a null field. Nulls sort last.
 *
 * @param orderBy an indexed field, or null to order by id
 */
public record IndexQuery(List<Condition> where, String orderBy, boolean descending, int limit, int offset) {
    public IndexQuery {
        where = List.copyOf(where);
    }

    public enum Op { EQ, NE, LT, LE, GT, GE, IN }

    public record Condition(String field, Op op, Object value) {}

    /** How many stored entities have {@code value} (normalized; may be null) in a field. */
    public record Group(Object value, long count) {}
}
