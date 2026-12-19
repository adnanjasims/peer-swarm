package dev.peerswarm.storage;

import java.util.Arrays;

/**
 * Thread-safe piece availability bitset using BEP 0003 MSB-first bit ordering.
 *
 * Piece 0 maps to the high bit (0x80) of byte 0 so toBytes() can be transmitted
 * directly in BITFIELD frames without bit-swapping.
 */
public final class Bitfield {

    private final int pieceCount;
    private final byte[] bytes;
    private int completedCount;

    public Bitfield(int pieceCount) {
        if (pieceCount <= 0) {
            throw new IllegalArgumentException("pieceCount must be positive");
        }
        this.pieceCount = pieceCount;
        this.bytes = new byte[(pieceCount + 7) / 8];
        this.completedCount = 0;
    }

    public static Bitfield full(int pieceCount) {
        Bitfield bf = new Bitfield(pieceCount);
        for (int i = 0; i < pieceCount; i++) {
            bf.set(i);
        }
        return bf;
    }

    public static Bitfield fromBytes(byte[] raw, int pieceCount) {
        int expectedBytes = (pieceCount + 7) / 8;
        if (raw == null || raw.length != expectedBytes) {
            throw new IllegalArgumentException(
                    "Invalid bitfield byte length: expected " + expectedBytes + ", got " + (raw == null ? 0 : raw.length));
        }
        // Spare trailing bits in the final byte must be zero per BEP 3
        int spareBits = expectedBytes * 8 - pieceCount;
        if (spareBits > 0) {
            int spareMask = (1 << spareBits) - 1;
            if ((raw[expectedBytes - 1] & spareMask) != 0) {
                throw new IllegalArgumentException("Non-zero spare bits in bitfield");
            }
        }
        Bitfield bf = new Bitfield(pieceCount);
        System.arraycopy(raw, 0, bf.bytes, 0, expectedBytes);
        int count = 0;
        for (int i = 0; i < pieceCount; i++) {
            if (bf.hasUnsafe(i)) {
                count++;
            }
        }
        bf.completedCount = count;
        return bf;
    }

    public synchronized boolean has(int pieceIndex) {
        checkBounds(pieceIndex);
        return hasUnsafe(pieceIndex);
    }

    private boolean hasUnsafe(int pieceIndex) {
        int byteIdx = pieceIndex >>> 3;
        int bitMask = 0x80 >>> (pieceIndex & 7);
        return (bytes[byteIdx] & bitMask) != 0;
    }

    /**
     * Marks a piece present and returns true only if the bit transitioned 0 -> 1.
     */
    public synchronized boolean set(int pieceIndex) {
        checkBounds(pieceIndex);
        int byteIdx = pieceIndex >>> 3;
        int bitMask = 0x80 >>> (pieceIndex & 7);
        if ((bytes[byteIdx] & bitMask) != 0) {
            return false;
        }
        bytes[byteIdx] |= (byte) bitMask;
        completedCount++;
        return true;
    }

    public synchronized boolean clear(int pieceIndex) {
        checkBounds(pieceIndex);
        int byteIdx = pieceIndex >>> 3;
        int bitMask = 0x80 >>> (pieceIndex & 7);
        if ((bytes[byteIdx] & bitMask) == 0) {
            return false;
        }
        bytes[byteIdx] &= (byte) ~bitMask;
        completedCount--;
        return true;
    }

    public synchronized int count() {
        return completedCount;
    }

    public synchronized int missingCount() {
        return pieceCount - completedCount;
    }

    public synchronized boolean isComplete() {
        return completedCount == pieceCount;
    }

    public int pieceCount() {
        return pieceCount;
    }

    public synchronized byte[] toBytes() {
        return Arrays.copyOf(bytes, bytes.length);
    }

    public synchronized Bitfield snapshot() {
        return fromBytes(toBytes(), pieceCount);
    }

    private void checkBounds(int index) {
        if (index < 0 || index >= pieceCount) {
            throw new IndexOutOfBoundsException("Piece index out of range: " + index);
        }
    }
}
