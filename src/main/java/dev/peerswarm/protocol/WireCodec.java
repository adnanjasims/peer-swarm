package dev.peerswarm.protocol;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;

/**
 * Binary encoder and decoder for the BEP 0003 TCP wire stream.
 *
 * Enforces a hard frame ceiling (MAX_FRAME_BYTES) before allocating buffers so a
 * malicious peer cannot trigger heap exhaustion with a forged length prefix.
 */
public final class WireCodec {

    // Maximum allowed wire frame payload: 1 MiB handles large bitfields and 16-64 KiB blocks safely
    public static final int MAX_FRAME_BYTES = 1024 * 1024;

    private WireCodec() {}

    public static void writeHandshake(DataOutputStream out, PeerMessage.Handshake handshake) throws IOException {
        out.writeByte(PeerMessage.PROTOCOL_BYTES.length);
        out.write(PeerMessage.PROTOCOL_BYTES);
        // 8 reserved extension bytes (all zero for baseline BEP 3)
        out.writeLong(0L);
        out.write(handshake.infoHash());
        out.write(handshake.peerId());
        out.flush();
    }

    public static PeerMessage.Handshake readHandshake(DataInputStream in) throws IOException {
        int pstrlen = in.readUnsignedByte();
        if (pstrlen != PeerMessage.PROTOCOL_BYTES.length) {
            throw new IOException("Unexpected protocol string length: " + pstrlen);
        }
        byte[] pstr = new byte[pstrlen];
        in.readFully(pstr);
        if (!Arrays.equals(pstr, PeerMessage.PROTOCOL_BYTES)) {
            throw new IOException("Unsupported wire protocol header");
        }
        //skip 8 reserved bytes
        in.readLong();
        byte[] infoHash = new byte[20];
        byte[] peerId = new byte[PeerMessage.PEER_ID_LENGTH];
        in.readFully(infoHash);
        in.readFully(peerId);
        return new PeerMessage.Handshake(infoHash, peerId);
    }

    public static int writeMessage(DataOutputStream out, PeerMessage msg) throws IOException {
        switch (msg.type()) {
            case KEEP_ALIVE -> {
                out.writeInt(0);
                out.flush();
                return 4;
            }
            case CHOKE -> {
                out.writeInt(1);
                out.writeByte(PeerMessage.ID_CHOKE);
                out.flush();
                return 5;
            }
            case UNCHOKE -> {
                out.writeInt(1);
                out.writeByte(PeerMessage.ID_UNCHOKE);
                out.flush();
                return 5;
            }
            case INTERESTED -> {
                out.writeInt(1);
                out.writeByte(PeerMessage.ID_INTERESTED);
                out.flush();
                return 5;
            }
            case NOT_INTERESTED -> {
                out.writeInt(1);
                out.writeByte(PeerMessage.ID_NOT_INTERESTED);
                out.flush();
                return 5;
            }
            case HAVE -> {
                out.writeInt(5);
                out.writeByte(PeerMessage.ID_HAVE);
                out.writeInt(msg.pieceIndex());
                out.flush();
                return 9;
            }
            case BITFIELD -> {
                byte[] bits = msg.payload();
                out.writeInt(1 + bits.length);
                out.writeByte(PeerMessage.ID_BITFIELD);
                out.write(bits);
                out.flush();
                return 5 + bits.length;
            }
            case REQUEST -> {
                out.writeInt(13);
                out.writeByte(PeerMessage.ID_REQUEST);
                out.writeInt(msg.pieceIndex());
                out.writeInt(msg.begin());
                out.writeInt(msg.length());
                out.flush();
                return 17;
            }
            case PIECE -> {
                byte[] block = msg.payload();
                out.writeInt(9 + block.length);
                out.writeByte(PeerMessage.ID_PIECE);
                out.writeInt(msg.pieceIndex());
                out.writeInt(msg.begin());
                out.write(block);
                out.flush();
                return 13 + block.length;
            }
            case CANCEL -> {
                out.writeInt(13);
                out.writeByte(PeerMessage.ID_CANCEL);
                out.writeInt(msg.pieceIndex());
                out.writeInt(msg.begin());
                out.writeInt(msg.length());
                out.flush();
                return 17;
            }
            default -> throw new IOException("Unhandled message type: " + msg.type());
        }
    }

    /**
     * Reads one complete message frame, or returns null on clean EOF between frames.
     */
    public static PeerMessage readMessage(DataInputStream in) throws IOException {
        int frameLen;
        try {
            frameLen = in.readInt();
        } catch (EOFException eof) {
            return null;
        }
        if (frameLen == 0) {
            return PeerMessage.keepAlive();
        }
        if (frameLen < 0 || frameLen > MAX_FRAME_BYTES) {
            throw new IOException("Rejecting oversized or negative wire frame: " + frameLen);
        }

        byte id = in.readByte();
        int bodyLen=frameLen - 1;
        return switch (id) {
            case PeerMessage.ID_CHOKE -> {
                requireLen(bodyLen, 0, "CHOKE");
                yield PeerMessage.choke();
            }
            case PeerMessage.ID_UNCHOKE -> {
                requireLen(bodyLen, 0, "UNCHOKE");
                yield PeerMessage.unchoke();
            }
            case PeerMessage.ID_INTERESTED -> {
                requireLen(bodyLen, 0, "INTERESTED");
                yield PeerMessage.interested();
            }
            case PeerMessage.ID_NOT_INTERESTED -> {
                requireLen(bodyLen, 0, "NOT_INTERESTED");
                yield PeerMessage.notInterested();
            }
            case PeerMessage.ID_HAVE -> {
                requireLen(bodyLen, 4, "HAVE");
                yield PeerMessage.have(in.readInt());
            }
            case PeerMessage.ID_BITFIELD -> {
                byte[] bits = new byte[bodyLen];
                in.readFully(bits);
                yield PeerMessage.bitfield(bits);
            }
            case PeerMessage.ID_REQUEST -> {
                requireLen(bodyLen, 12, "REQUEST");
                int idx = in.readInt();
                int begin = in.readInt();
                int len = in.readInt();
                yield PeerMessage.request(idx, begin, len);
            }
            case PeerMessage.ID_PIECE -> {
                if (bodyLen < 8) {
                    throw new IOException("Truncated PIECE frame: " + bodyLen);
                }
                int idx = in.readInt();
                int begin = in.readInt();
                byte[] block = new byte[bodyLen - 8];
                in.readFully(block);
                yield PeerMessage.piece(idx, begin, block);
            }
            case PeerMessage.ID_CANCEL -> {
                requireLen(bodyLen, 12, "CANCEL");
                int idx = in.readInt();
                int begin = in.readInt();
                int len = in.readInt();
                yield PeerMessage.cancel(idx, begin, len);
            }
            default -> {
                //skip unknown extension message bodies gracefully without breaking stream sync
                byte[] ignored = new byte[bodyLen];
                in.readFully(ignored);
                yield PeerMessage.keepAlive();
            }
        };
    }

    private static void requireLen(int actual, int expected, String name) throws IOException {
        if (actual != expected) {
            throw new IOException("Invalid " + name + " payload size: expected " + expected + ", got " + actual);
        }
    }
}
