package io.strata.spi;

import io.strata.Codec;
import io.strata.EntityType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

/**
 * The indexed fields of one entity type, handed to the store when the type is registered, and
 * how to read their values from stored state. A store that supports queries keeps these values
 * current with every commit.
 *
 * @param values the indexed values of stored state, by field; each a {@link Kind}'s Java type or null
 */
public record Index(String type, List<Field> fields, Function<byte[], Map<String, Object>> values) {
    public Index {
        fields = List.copyOf(fields);
    }

    public record Field(String name, Kind kind) {}

    /** What an indexed value is, and the one Java type it's held as. */
    public enum Kind {
        /** String (also enums by name, UUIDs). */
        TEXT,
        /** Long. */
        LONG,
        /** Double. */
        DOUBLE,
        /** BigDecimal. */
        DECIMAL,
        /** Boolean. */
        BOOLEAN,
        /** Instant. */
        TIME,
        /** LocalDate. */
        DATE;

        /** The kind for a field of this Java type; throws for types that can't be indexed. */
        public static Kind of(Class<?> t) {
            if (t == String.class || t.isEnum() || t == UUID.class) return TEXT;
            if (t == long.class || t == int.class || t == short.class || t == byte.class
                    || t == Long.class || t == Integer.class || t == Short.class || t == Byte.class) return LONG;
            if (t == double.class || t == float.class || t == Double.class || t == Float.class) return DOUBLE;
            if (t == BigDecimal.class || t == BigInteger.class) return DECIMAL;
            if (t == boolean.class || t == Boolean.class) return BOOLEAN;
            if (t == Instant.class || t == OffsetDateTime.class || t == ZonedDateTime.class) return TIME;
            if (t == LocalDate.class) return DATE;
            throw new IllegalArgumentException(t.getName() + " can't be indexed: use a string, enum, UUID, number, boolean, "
                    + "BigDecimal, Instant, OffsetDateTime, ZonedDateTime or LocalDate");
        }

        /** {@code v} as this kind's Java type; throws if it isn't one of this kind. Null stays null. */
        public Object normalize(Object v) {
            if (v == null) return null;
            Object out = switch (this) {
                case TEXT -> v instanceof Enum<?> e ? e.name() : v instanceof String || v instanceof UUID ? v.toString() : null;
                case LONG -> v instanceof Long || v instanceof Integer || v instanceof Short || v instanceof Byte ? ((Number) v).longValue()
                        : v instanceof BigInteger b ? b.longValueExact() : null;
                case DOUBLE -> v instanceof Number n && !(v instanceof BigDecimal) ? n.doubleValue() : null;
                case DECIMAL -> v instanceof BigDecimal d ? d : v instanceof BigInteger b ? new BigDecimal(b)
                        : v instanceof Long || v instanceof Integer ? BigDecimal.valueOf(((Number) v).longValue()) : null;
                case BOOLEAN -> v instanceof Boolean ? v : null;
                case TIME -> v instanceof Instant ? v : v instanceof OffsetDateTime o ? o.toInstant() : v instanceof ZonedDateTime z ? z.toInstant() : null;
                case DATE -> v instanceof LocalDate ? v : null;
            };
            if (out == null) throw new IllegalArgumentException(v.getClass().getSimpleName() + " " + v + " isn't a " + name().toLowerCase() + " value");
            return out;
        }
    }

    /** The index of an entity type's {@link EntityType#indexes() indexed fields}, reading stored state with {@code codec}. */
    @SuppressWarnings("unchecked")
    public static Index of(EntityType<?> type, Codec codec) {
        List<Field> fields = new ArrayList<>();
        Map<String, Class<?>> javaTypes = type.indexes();
        javaTypes.forEach((name, t) -> fields.add(new Field(name, Kind.of(t))));
        return new Index(type.name(), fields, state -> {
            // State written by older code is migrated first, so its values are read under today's names.
            Object raw = type.version() > 1 ? codec.convert(type.decodeState(codec, state), Object.class) : codec.decode(state, Object.class);
            Map<String, Object> values = new LinkedHashMap<>();
            for (Field f : fields) {
                Object v = raw instanceof Map<?, ?> m ? ((Map<String, Object>) m).get(f.name()) : null;
                values.put(f.name(), v == null ? null : f.kind().normalize(codec.convert(v, javaTypes.get(f.name()))));
            }
            return values;
        });
    }
}
