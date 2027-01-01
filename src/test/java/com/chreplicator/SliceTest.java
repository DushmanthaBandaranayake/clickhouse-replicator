package com.chreplicator;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SliceTest {

    private static final Slice OLD_ROWS = new Slice(10L, 20L, null, 500L);

    @Test
    void futureRowsLieBeyondAGap() {
        Slice slice = OLD_ROWS.withFutureRows(900L);
        assertThat(slice).isEqualTo(new Slice(10L, 20L, 900L, 500L));
        assertThat(slice.hasGap()).isTrue();
        assertThat(slice.withoutFutureRows()).isEqualTo(OLD_ROWS);
    }

    @Test
    void otherSlicesHaveNoGap() {
        Slice newRows = new Slice(null, null, 500L, 600L);
        assertThat(OLD_ROWS.hasGap()).isFalse();
        assertThat(newRows.hasGap()).isFalse();
        assertThat(newRows.withoutFutureRows()).isEqualTo(newRows);
    }
}
