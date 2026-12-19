package dev.peerswarm.bencode;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Strict BEP 0003 Bencode encoder and decoder.
 *
 * Byte strings stay as raw byte[] on decode so binary fields like piece hashes
 * never suffer UTF-8 replacement corruption. Dictionary keys are sorted by raw
 * lexicographical byte order on encode, which is required for deterministic
 * info-hash calculation across peers.
 */
public final class Bencode {

    private Bencode() {}

    public static byte[] encode(Object value) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(256);
        writeValue(out, value);
        return out.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private static void writeValue(ByteArrayOutputStream out, Object value) {
        if (value instanceof byte[] bytes) {
            writeBytes(out, bytes);
        } else if (value instanceof String str) {
            writeBytes(out, str.getBytes(StandardCharsets.UTF_8));
        } else if (value instanceof Number num) {
            out.write('i');
            byte[] digits = Long.toString(num.longValue()).getBytes(StandardCharsets.US_ASCII);
            out.write(digits, 0, digits.length);
            out.write('e');
        } else if (value instanceof List<?> list) {
            out.write('l');
            for (Object item : list) {
                writeValue(out, item);
            }
            out.write('e');
        } else if (value instanceof Map<?, ?> map) {
            //BEP 3 requires keys in raw lexicographical byte order
            TreeMap<byte[], Object> sorted = new TreeMap<>(Bencode::compareUnsignedBytes);
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                byte[] keyBytes;
                if (entry.getKey() instanceof byte[] b) {
                    keyBytes = b;
                } else {
                    keyBytes = entry.getKey().toString().getBytes(StandardCharsets.UTF_8);
                }
                sorted.put(keyBytes, entry.getValue());
            }
            out.write('d');
            for (Map.Entry<byte[], Object> entry : sorted.entrySet()) {
                writeBytes(out, entry.getKey());
                writeValue(out, entry.getValue());
            }
            out.write('e');
        } else {
            throw new IllegalArgumentException("Unsupported bencode type: " + (value == null ? "null" : value.getClass()));
        }
    }

    private static void writeBytes(ByteArrayOutputStream out, byte[] data) {
        byte[] lenPrefix = Integer.toString(data.length).getBytes(StandardCharsets.US_ASCII);
        out.write(lenPrefix, 0, lenPrefix.length);
        out.write(':');
        out.write(data, 0, data.length);
    }

    private static int compareUnsignedBytes(byte[] a, byte[] b) {
        int minLen = Math.min(a.length, b.length);
        for (int i=0; i < minLen; i++) {
            int diff = Byte.toUnsignedInt(a[i]) - Byte.toUnsignedInt(b[i]);
            if (diff != 0) {
                return diff;
            }
        }
        return Integer.compare(a.length, b.length);
    }

    public static Object decode(byte[] input) {
        if (input == null || input.length == 0) {
            throw new IllegalArgumentException("Empty bencode payload");
        }
        Cursor cursor = new Cursor(input);
        Object result = parseValue(cursor);
        if (cursor.pos != input.length) {
            throw new IllegalArgumentException("Trailing bytes after bencode value at offset " + cursor.pos);
        }
        return result;
    }

    /**
     * Extracts the exact raw byte slice of a top-level dictionary entry (used to
     * hash the canonical bencoded 'info' dictionary without re-encoding).
     */
    public static byte[] extractRawDictValue(byte[] input, String targetKey) {
        Cursor cursor = new Cursor(input);
        if (cursor.peek() != 'd') {
            throw new IllegalArgumentException("Expected top-level dictionary");
        }
        cursor.pos++;
        while (cursor.hasMore() && cursor.peek() != 'e') {
            byte[] keyBytes = parseByteString(cursor);
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            int valStart = cursor.pos;
            parseValue(cursor);
            int valEnd = cursor.pos;
            if (targetKey.equals(key)) {
                byte[] slice = new byte[valEnd - valStart];
                System.arraycopy(input, valStart, slice, 0, slice.length);
                return slice;
            }
        }
        throw new IllegalArgumentException("Key not found in bencoded dictionary: " + targetKey);
    }

    public static String asString(Object val) {
        if (val instanceof byte[] b) {
            return new String(b, StandardCharsets.UTF_8);
        }
        if (val instanceof String s) {
            return s;
        }
        throw new IllegalArgumentException("Expected byte string, got " + val);
    }

    public static byte[] asBytes(Object val) {
        if (val instanceof byte[] b) {
            return b;
        }
        if (val instanceof String s) {
            return s.getBytes(StandardCharsets.UTF_8);
        }
        throw new IllegalArgumentException("Expected byte[], got " + val);
    }

    public static long asLong(Object val) {
        if (val instanceof Number n) {
            return n.longValue();
        }
        throw new IllegalArgumentException("Expected integer, got " + val);
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> asDict(Object val) {
        if (val instanceof Map<?, ?> m) {
            return (Map<String, Object>) m;
        }
        throw new IllegalArgumentException("Expected dictionary, got " + val);
    }

    private static Object parseValue(Cursor c) {
        if (!c.hasMore()) {
            throw new IllegalArgumentException("Unexpected end of bencode stream");
        }
        byte b = c.peek();
        if (b == 'i') {
            return parseInt(c);
        } else if (b == 'l') {
            return parseList(c);
        } else if (b == 'd') {
            return parseDict(c);
        } else if (b >= '0' && b <= '9') {
            return parseByteString(c);
        }
        throw new IllegalArgumentException("Invalid bencode token '" + (char) b + "' at offset " + c.pos);
    }

    private static long parseInt(Cursor c) {
        c.pos++; //skip 'i'
        int start = c.pos;
        while (c.hasMore() && c.data[c.pos] != 'e') {
            c.pos++;
        }
        if (!c.hasMore()) {
            throw new IllegalArgumentException("Unterminated integer starting at " + start);
        }
        String raw = new String(c.data, start, c.pos - start, StandardCharsets.US_ASCII);
        c.pos++; // skip 'e'
        // Reject leading zeros and negative zero per BEP 3
        if (raw.isEmpty() || raw.equals("-0") || (raw.length() > 1 && raw.charAt(0) == '0')
                || (raw.startsWith("-0") && raw.length() > 1)) {
            throw new IllegalArgumentException("Malformed bencode integer: " + raw);
        }
        return Long.parseLong(raw);
    }

    private static byte[] parseByteString(Cursor c) {
        int start = c.pos;
        while (c.hasMore() && c.data[c.pos] != ':') {
            c.pos++;
        }
        if (!c.hasMore()) {
            throw new IllegalArgumentException("Missing ':' in byte string at " + start);
        }
        int len = Integer.parseInt(new String(c.data, start, c.pos - start, StandardCharsets.US_ASCII));
        if (len < 0) {
            throw new IllegalArgumentException("Negative byte string length: " + len);
        }
        c.pos++; // skip ':'
        if (c.pos + len > c.data.length) {
            throw new IllegalArgumentException("Byte string length exceeds remaining input");
        }
        byte[] out = new byte[len];
        System.arraycopy(c.data, c.pos, out, 0, len);
        c.pos += len;
        return out;
    }

    private static List<Object> parseList(Cursor c) {
        c.pos++; // skip 'l'
        List<Object> list = new ArrayList<>();
        while (c.hasMore() && c.peek() != 'e') {
            list.add(parseValue(c));
        }
        if (!c.hasMore()) {
            throw new IllegalArgumentException("Unterminated list");
        }
        c.pos++;
        return list;
    }

    private static Map<String, Object> parseDict(Cursor c) {
        c.pos++; //skip 'd'
        Map<String, Object> map = new TreeMap<>();
        while (c.hasMore() && c.peek() != 'e') {
            byte[] keyBytes = parseByteString(c);
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            Object val = parseValue(c);
            map.put(key, val);
        }
        if (!c.hasMore()) {
            throw new IllegalArgumentException("Unterminated dictionary");
        }
        c.pos++;
        return map;
    }

    private static final class Cursor {
        final byte[] data;
        int pos;

        Cursor(byte[] data) {
            this.data = data;
        }

        boolean hasMore() {
            return pos < data.length;
        }

        byte peek() {
            return data[pos];
        }
    }
}
