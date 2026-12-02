package io.strata.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * A state field that queries can filter and sort by ({@code runtime.query(Order.class)}). The
 * store writes its value into an indexed column in the same transaction as the state, so a query
 * sees every command that has replied. Fields without it cost nothing.
 *
 * <pre>{@code
 * @Entity
 * public class Issue {
 *     @Indexed Status status;
 *     @Indexed String organisation;
 *     @Indexed Instant due;
 * }
 * }</pre>
 *
 * Indexable types: strings, enums, UUIDs, booleans, whole numbers, floating-point numbers,
 * {@code BigDecimal}/{@code BigInteger}, {@code Instant}, {@code OffsetDateTime},
 * {@code ZonedDateTime} and {@code LocalDate}. Only persistent entities can have indexed fields.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.FIELD)
public @interface Indexed {}
