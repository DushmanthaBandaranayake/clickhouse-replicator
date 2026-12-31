package com.chreplicator;

import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class SqlTest {

    @Test
    void quotesNamesAndStrings() {
        assertThat(Sql.id("we`ird\\")).isEqualTo("`we\\`ird\\\\`");
        assertThat(Sql.string("it's \\")).isEqualTo("'it\\'s \\\\'");
    }

    @Test
    void readsTabSeparatedFields() {
        assertThat(Sql.parseTabSeparated("a\tb c\t\t\\N")).containsExactly("a", "b c", "", null);
        assertThat(Sql.parseTabSeparated("line\\nbreak\\ttab\\\\ quote\\' \\\\N")).containsExactly("line\nbreak\ttab\\ quote' \\N");
    }

    @Test
    void splitsOnlyOnTopLevelCommas() {
        assertThat(Sql.splitList("a, f(b, c), [1, 2], 'x, y', `z, z`")).containsExactly("a", "f(b, c)", "[1, 2]", "'x, y'", "`z, z`");
        assertThat(Sql.splitList("'it\\'s, one', b")).containsExactly("'it\\'s, one'", "b");
        assertThat(Sql.splitList("")).isEmpty();
    }

    @Test
    void findsKeywordsOnlyAsWholeWordsOutsideBracketsAndQuotes() {
        Set<String> ttl = Set.of("TTL");
        assertThat(Sql.findKeyword("ORDER BY (TTL) TTL d", ttl)).isEqualTo(15);
        assertThat(Sql.findKeyword("ORDER BY `TTL` , 'TTL' MY_TTL TTLS", ttl)).isEqualTo(-1);
    }
}
