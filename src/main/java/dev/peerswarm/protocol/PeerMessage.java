package dev.peerswarm.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * BEP 0003 peer wire protocol frames.
 *
 * All multi-byte fields use big-endian network byte order. Handshakes are 68
 * fixed bytes; subsequent messages are length-prefixed with a 4-byte uint32
 * payload length followed by a 1-byte message ID (except keep-alive, length 0).
 */
public final class PeerMessage {

    public static final String PROTOCOL_STRING = "BitTorrent protocol";
    public static final byte[] PROTOCOL_BYTES = PROTOCOL_STRING.getBytes(StandardCharsets.US_ASCII);
    public static final int HANDSHAKE_LENGTH = 49 + PROTOCOL_BYTES.length; // 68 bytes
    public static final int PEER_ID_LENGTH = 20;

    // BEP 3 message type IDs
    public static final byte ID_CHOKE = 0;
    public static final byte ID_UNCHOKE = 1;
    public static final byte ID_INTERESTED = 2;
    public static final byte ID_NOT_INTERESTED = 3;
    public static final byte ID_HAVE = 4;
    public static final byte ID_BITFIELD = 5;
    public static final byte ID_REQUEST = 6;
    public static final byte ID_PIECE = 7;
    public static final byte ID_CANCEL = 8;

    public enum Type {
        KEEP_ALIVE,
        CHOKE,
        UNCHOKE,
        INTERESTED,
        NOT_INTERESTED,
        HAVE,
        BITFIELD,
        REQUEST,
        PIECE,
        CANCEL
    }

    public record Handshake(byte[] infoHash, byte[] peerId) {
        public Handshake {
            if (infoHash == null || infoHash.length != 20) {
                throw new IllegalArgumentException("infoHash must be 20 bytes");
            }
            if (peerId == null || peerId.length != PEER_ID_LENGTH) {
                throw new IllegalArgumentException("peerId must be 20 bytes");
            }
            infoHash = infoHash.clone();
            peerId = peerId.clone();
        }

        public String peerIdAscii() {
            return new String(peerId, StandardCharsets.US_ASCII).trim();
        }
    }

    private final Type type;
    private final int pieceIndex;
    private final int begin;
    private final int length;
    private final byte[] payload;

    private PeerMessage(Type type, int pieceIndex, int begin, int length, byte[] payload) {
        this.type = type;
        this.pieceIndex = pieceIndex;
        this.begin = begin;
        this.length = length;
        this.payload = payload;
    }

    public static PeerMessage keepAlive() {
        return new PeerMessage(Type.KEEP_ALIVE, -1, 0, 0, null);
    }

    public static PeerMessage choke() {
        return new PeerMessage(Type.CHOKE, -1, 0, 0, null);
    }

    public static PeerMessage unchoke() {
        return new PeerMessage(Type.UNCHOKE, -1, 0, 0, null);
    }

    public static PeerMessage interested() {
        return new PeerMessage(Type.INTERESTED, -1, 0, 0, null);
    }

    public static PeerMessage notInterested() {
        return new PeerMessage(Type.NOT_INTERESTED, -1, 0, 0, null);
    }

    public static PeerMessage have(int pieceIndex) {
        return new PeerMessage(Type.HAVE, pieceIndex, 0, 0, null);
    }

    public static PeerMessage bitfield(byte[] rawBits) {
        return new PeerMessage(Type.BITFIELD, -1, 0, rawBits.length, rawBits.clone());
    }

    public static PeerMessage request(int pieceIndex, int begin, int length) {
        return new PeerMessage(Type.REQUEST, pieceIndex, begin, length, null);
    }

    public static PeerMessage piece(int pieceIndex, int begin, byte[] block) {
        return new PeerMessage(Type.PIECE, pieceIndex, begin, block.length, block);
    }

    public static PeerMessage cancel(int pieceIndex, int begin, int length) {
        return new PeerMessage(Type.CANCEL, pieceIndex, begin, length, null);
    }

    public static byte[] formatPeerId(String label) {
        //Standard Azureus-style prefix "-PS0100-" followed by 12 ASCII identifier bytes
        String prefix = "-PS0100-";
        byte[] id = new byte[PEER_ID_LENGTH];
        Arrays.fill(id, (byte) '0');
        byte[] full = (prefix + label).getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(full, 0, id, 0, Math.min(full.length, PEER_ID_LENGTH));
        return id;
    }

    public Type type() {
        return type;
    }

    public int pieceIndex() {
        return pieceIndex;
    }

    public int begin() {
        return begin;
    }

    public int length() {
        return length;
    }

    public byte[] payload() {
        return payload;
    }
}
