package com.chreplicator;

import com.chreplicator.TableInfo.Column;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TablePairTest {

    private static String hashable(String type) {
        return TablePair.hashable(new Column("c", type, ""));
    }

    /** cityHash64 returns NULL if any argument is NULL, so no expression may be NULL. */
    @Test
    void checksumsNeverSeeNull() {
        assertThat(hashable("Float64")).isEqualTo("`c`");
        assertThat(hashable("LowCardinality(UInt32)")).isEqualTo("`c`");
        assertThat(hashable("Array(LowCardinality(String))")).isEqualTo("`c`");
        assertThat(hashable("Nullable(DateTime64(6))")).isEqualTo("isNull(`c`), ifNull(`c`, defaultValueOfTypeName('DateTime64(6)'))");
        assertThat(hashable("LowCardinality(Nullable(String))")).isEqualTo("isNull(`c`), ifNull(`c`, defaultValueOfTypeName('String'))");
        assertThat(hashable("Array(Nullable(Float64))")).isEqualTo("toString(`c`)");
        assertThat(hashable("Map(String, Float64)")).isEqualTo("toString(`c`)");
    }
}
