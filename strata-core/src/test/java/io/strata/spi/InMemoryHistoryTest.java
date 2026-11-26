package io.strata.spi;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class InMemoryHistoryTest {
    static <T> T join(java.util.concurrent.CompletionStage<T> s) { return s.toCompletableFuture().join(); }

    @Test
    void keepsTheNewestVersions() {
        var store = new InMemoryStateStore(2);
        long rev = 0;
        for (int i = 1; i <= 3; i++) rev = join(store.commit("o", "1", rev, new Commit(("" + i).getBytes(), null, null, null, null, List.of(), List.of(), "c" + i)));
        var h = join(store.history("o", "1", 10));
        assertEquals(List.of(3L, 2L), h.stream().map(HistoryEntry::revision).toList());
        assertEquals("c3", h.get(0).command());
        assertTrue(join(new InMemoryStateStore().history("o", "1", 10)).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> new InMemoryStateStore(-1));
    }
}
