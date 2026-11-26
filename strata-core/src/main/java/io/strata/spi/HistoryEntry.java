package io.strata.spi;

import java.time.Instant;

/** One past version of an entity: the state its {@code revision} committed, when, and by which command (null if unknown). */
public record HistoryEntry(long revision, Instant at, String command, byte[] state) {}
