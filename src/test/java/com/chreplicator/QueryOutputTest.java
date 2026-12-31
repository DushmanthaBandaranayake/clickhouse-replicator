package com.chreplicator;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The samples were sent by ClickHouse 24.3.6.48. */
class QueryOutputTest {

    /** The whole answer to a query for an unknown column. */
    private static final byte[] REFUSED = Base64.getDecoder().decode(
            "w4TW35J7m+tgn0amwLvMDoKrAAAAoQAAAPA/Q29kZTogNDcuIERCOjpFeGNlcHRpb246IFVua25vd24gZXhwcmVzc2lvbiBpZGVudGlmaWVyIC" +
            "dub3BlJyBpbiBzY29wZSBTRUxFQ1QgFgDxHyBGUk9NIHBhZS5yZWZfcmF0ZXMuIChVTktOT1dOX0lERU5USUZJRVIpICh2ZXJZAPANMjQuMy42" +
            "LjQ4IChvZmZpY2lhbCBidWlsZCkpCg==");
    /** The last bytes of a result that ended after three million rows, because of an error. */
    private static final byte[] FAILED_HALFWAY = Base64.getDecoder().decode(
            "////////////////////////////////////////////ZFAAAAAAAEx1ZoQrgD1fGx4en88unuGC+wAAAEsBAADwXUNvZGU6IDM5NS4gREI6Ok" +
            "V4Y2VwdGlvbjogdGhpcyBwYXJ0IGlzIGJyb2tlbjogd2hpbGUgZXhlY3V0aW5nICdGVU5DVElPTiB0aHJvd0lmKGVxdWFscyhfX3RhYmxlMS5u" +
            "dW1iZXIsIDMwMAIA/wFfVUludDMyKSA6OiAwLCAnZgAAUCdfU3RyXQCPOjogMikgLT5cAB0PVwALICkggwCUOCA6IDMnLiAowQDwM19USFJPV1" +
            "9JRl9WQUxVRV9JU19OT05fWkVSTykgKHZlcnNpb24gMjQuMy42LjQ4IChvZmZpY2lhbCBidWlsZCkpCg==");

    private static QueryOutput read(byte[] data, int atOnce) throws IOException {
        var output = new QueryOutput(new ByteArrayInputStream(data));
        byte[] buffer = new byte[atOnce];
        while (output.read(buffer) >= 0) {
            // only the end matters
        }
        return output;
    }

    @Test
    void findsTheMessageOfARefusedQuery() throws IOException {
        assertThat(read(REFUSED, 1000).error()).isEqualTo("Code: 47. DB::Exception: Unknown expression identifier 'nope' in scope "
                + "SELECT nope FROM pae.ref_rates. (UNKNOWN_IDENTIFIER) (version 24.3.6.48 (official build))");
    }

    @Test
    void findsTheMessageBehindRowsHoweverTheyArrive() throws IOException {
        byte[] rows = new byte[200_000];
        Arrays.fill(rows, (byte) 0x82);
        byte[] all = Arrays.copyOf(rows, rows.length + FAILED_HALFWAY.length);
        System.arraycopy(FAILED_HALFWAY, 0, all, rows.length, FAILED_HALFWAY.length);
        for (int atOnce : new int[] {1, 7, 16384, 65536, 70_000, 1_000_000}) {
            assertThat(read(all, atOnce).error()).startsWith("Code: 395. DB::Exception: this part is broken: while executing")
                    .endsWith("(version 24.3.6.48 (official build))");
        }
    }

    @Test
    void doesNotInventMessages() throws IOException {
        assertThat(read(new byte[0], 10).error()).isNull();
        assertThat(read("Code: 516. DB::Exception: not compressed".getBytes(), 10).error()).isNull();
        assertThat(read(Arrays.copyOf(REFUSED, REFUSED.length - 1), 10).error()).isNull();
    }

    @Test
    void remembersThatReadingFailed() {
        var broken = new IOException("connection reset");
        var output = new QueryOutput(new InputStream() {
            @Override
            public int read() throws IOException {
                throw broken;
            }
        });
        assertThatThrownBy(output::read).isSameAs(broken);
        assertThat(output.failure()).isSameAs(broken);
    }
}
