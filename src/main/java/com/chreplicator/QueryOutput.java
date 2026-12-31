package com.chreplicator;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The compressed output of a query. If the query fails after rows have been sent, ClickHouse can only add the error
 * message to them, as one last compressed block. This class remembers the end of the output, to find it there.
 */
final class QueryOutput extends FilterInputStream {

    private static final int KEPT = 64 << 10;
    /** Every block starts with a checksum, then the method, the size of the block without the checksum, and the unpacked size. */
    private static final int CHECKSUM_BYTES = 16;
    private static final int HEADER_BYTES = 9;
    private static final byte LZ4 = (byte) 0x82;
    private static final Pattern ERROR = Pattern.compile("Code: \\d+\\. DB::.*", Pattern.DOTALL);

    /** Used as a ring: the byte at position p of the output is kept at p % KEPT. */
    private final byte[] kept = new byte[KEPT];
    private long length;
    private IOException failure;

    QueryOutput(InputStream output) {
        super(output);
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] buffer, int offset, int wanted) throws IOException {
        try {
            int read = super.read(buffer, offset, wanted);
            if (read > 0) {
                remember(buffer, offset, read);
            }
            return read;
        } catch (IOException e) {
            synchronized (this) {
                failure = e;
            }
            throw e;
        }
    }

    private synchronized void remember(byte[] buffer, int offset, int read) {
        int from = offset + Math.max(0, read - KEPT);
        length += from - offset;
        while (from < offset + read) {
            int at = (int) (length % KEPT);
            int fitting = Math.min(offset + read - from, KEPT - at);
            System.arraycopy(buffer, from, kept, at, fitting);
            from += fitting;
            length += fitting;
        }
    }

    private byte[] end() {
        if (length <= KEPT) {
            return Arrays.copyOf(kept, (int) length);
        }
        int start = (int) (length % KEPT);
        byte[] end = new byte[KEPT];
        System.arraycopy(kept, start, end, 0, KEPT - start);
        System.arraycopy(kept, 0, end, KEPT - start, start);
        return end;
    }

    /** What went wrong while reading, or null. */
    synchronized IOException failure() {
        return failure;
    }

    /** The message with which the query failed, or null if the output does not end with one. */
    synchronized String error() {
        byte[] end = end();
        ByteBuffer data = ByteBuffer.wrap(end).order(ByteOrder.LITTLE_ENDIAN);
        // The start of the last block is unknown, but its size has to fit.
        for (int block = CHECKSUM_BYTES; block <= end.length - HEADER_BYTES; block++) {
            if (data.get(block) == LZ4 && data.getInt(block + 1) == end.length - block) {
                Matcher message = ERROR.matcher(new String(unpack(end, block + HEADER_BYTES), StandardCharsets.UTF_8));
                if (message.find()) {
                    return message.group().strip();
                }
            }
        }
        return null;
    }

    /** Unpacks LZ4 data that reaches to the end; stops where it is not valid. */
    private static byte[] unpack(byte[] end, int from) {
        byte[] text = new byte[KEPT];
        int size = 0;
        int next = from;
        try {
            while (next < end.length) {
                int token = end[next++];
                int literals = token >> 4 & 15;
                if (literals == 15) {
                    do {
                        literals += end[next] & 0xff;
                    } while (end[next++] == -1);
                }
                System.arraycopy(end, next, text, size, literals);
                next += literals;
                size += literals;
                if (next >= end.length) {
                    break;
                }
                int distance = end[next++] & 0xff | (end[next++] & 0xff) << 8;
                int repeated = token & 15;
                if (repeated == 15) {
                    do {
                        repeated += end[next] & 0xff;
                    } while (end[next++] == -1);
                }
                for (int i = 0; i < repeated + 4; i++, size++) {
                    text[size] = text[size - distance];
                }
            }
        } catch (IndexOutOfBoundsException e) {
            // Whatever could be read is still better than nothing.
        }
        return Arrays.copyOf(text, size);
    }
}
