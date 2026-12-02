package io.strata.spi;

/** An entity a {@link StateStore#query query} found: its id, revision and stored state. */
public record Found(String id, long revision, byte[] state) {}
