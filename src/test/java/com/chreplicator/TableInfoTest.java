package com.chreplicator;

import com.chreplicator.TableInfo.Column;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class TableInfoTest {

    private static TableInfo table(String partitionKey, String sortingKey, String fullEngine) {
        return new TableInfo(new TableName("pae", "outright_price"), "MergeTree", partitionKey, sortingKey, fullEngine, List.of(
                new Column("timestamp", "DateTime64(6)", ""), new Column("date", "Date", ""), new Column("update_date", "Date", ""),
                new Column("pair", "String", ""), new Column("created", "DateTime", "DEFAULT"), new Column("day", "Date", "ALIAS")));
    }

    private static TableInfo withTtl(String ttl) {
        return table("", "pair", "MergeTree PARTITION BY toYYYYMM(timestamp) ORDER BY (timestamp, date) TTL " + ttl + " SETTINGS index_granularity = 8192");
    }

    @Test
    void findsTheTtlClause() {
        assertThat(withTtl("date + toIntervalDay(30)").ttlClause()).isEqualTo("date + toIntervalDay(30)");
        assertThat(withTtl("date + toIntervalDay(30)").deletingTtls()).containsExactly("date + toIntervalDay(30)");
        assertThat(table("", "pair", "MergeTree ORDER BY pair SETTINGS index_granularity = 8192").ttlClause()).isEmpty();
        assertThat(table("", "pair", "MergeTree ORDER BY pair").deletingTtls()).isEmpty();
    }

    @Test
    void onlyDeletingTtlsCount() {
        TableInfo table = withTtl("date + toIntervalDay(7) TO VOLUME 'cold', date + toIntervalDay(9) RECOMPRESS CODEC(ZSTD(9)), "
                + "date + toIntervalDay(30) WHERE pair = 'x', created + toIntervalDay(100)");
        assertThat(table.deletingTtls()).containsExactly("date + toIntervalDay(30)", "created + toIntervalDay(100)");
        assertThat(table.aggregatesOnTtl()).isFalse();
        assertThat(withTtl("date + toIntervalDay(30) GROUP BY pair SET created = max(created)").aggregatesOnTtl()).isTrue();
    }

    @Test
    void splitsByTheFirstTimeInTheSortKeyOrElseThePartitionKey() {
        assertThat(table("toYYYYMM(date)", "timestamp, date, gccMurmurHash(pair)", "").timeColumn().name()).isEqualTo("timestamp");
        assertThat(table("", "pair, toStartOfHour(created)", "").timeColumn().name()).isEqualTo("created");
        assertThat(table("toYYYYMM(update_date)", "pair", "").timeColumn().name()).as("not date, although its name contains that").isEqualTo("update_date");
        assertThat(table("", "pair", "").timeColumn()).isNull();
    }
}
