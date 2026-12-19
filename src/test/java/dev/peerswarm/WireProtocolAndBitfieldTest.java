package dev.peerswarm;

import dev.peerswarm.protocol.PeerMessage;
import dev.peerswarm.protocol.WireCodec;
import dev.peerswarm.storage.Bitfield;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class WireProtocolAndBitfieldTest {

    @Test
    void roundTripsHandshakeAndAllWireMessages() throws Exception {
        byte[] infoHash = new byte[20];
        for (int i=0; i < 20; i++) {
            infoHash[i] = (byte) (i + 1);
        }
        byte[] peerId = PeerMessage.formatPeerId("node-alpha");
        PeerMessage.Handshake hs = new PeerMessage.Handshake(infoHash, peerId);

        List<PeerMessage> messages = List.of(
                PeerMessage.keepAlive(),
                PeerMessage.choke(),
                PeerMessage.unchoke(),
                PeerMessage.interested(),
                PeerMessage.notInterested(),
                PeerMessage.have(17),
                PeerMessage.bitfield(new byte[]{(byte) 0xF0, 0x00}),
                PeerMessage.request(3, 16384, 16384),
                PeerMessage.piece(3, 16384, new byte[]{1, 2, 3, 4, 5}),
                PeerMessage.cancel(3, 16384, 16384)
        );

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        WireCodec.writeHandshake(dos, hs);
        for (PeerMessage m : messages) {
            WireCodec.writeMessage(dos, m);
        }

        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(baos.toByteArray()));
        PeerMessage.Handshake readHs = WireCodec.readHandshake(dis);
        assertArrayEquals(infoHash, readHs.infoHash());
        assertArrayEquals(peerId, readHs.peerId());

        for (PeerMessage expected : messages) {
            PeerMessage actual = WireCodec.readMessage(dis);
            assertNotNull(actual);
            assertEquals(expected.type(), actual.type());
            assertEquals(expected.pieceIndex(), actual.pieceIndex());
            assertEquals(expected.begin(), actual.begin());
            assertEquals(expected.length(), actual.length());
            if (expected.payload() != null) {
                assertArrayEquals(expected.payload(), actual.payload());
            }
        }
        assertNull(WireCodec.readMessage(dis));
    }

    @Test
    void rejectsOversizedWireFrameBeforeAllocatingHeap() throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeInt(WireCodec.MAX_FRAME_BYTES + 1024);
        dos.writeByte(PeerMessage.ID_PIECE);

        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(baos.toByteArray()));
        assertThrows(IOException.class, () -> WireCodec.readMessage(dis));
    }

    @Test
    void bitfieldFollowsBep3MsbOrderingAndRejectsNonZeroSpareBits() {
        Bitfield bf = new Bitfield(10);
        assertTrue(bf.set(0));
        assertFalse(bf.set(0)); //already set
        assertTrue(bf.set(7));
        assertTrue(bf.set(9));
        assertEquals(3, bf.count());
        assertEquals(7, bf.missingCount());

        byte[] raw = bf.toBytes();
        assertEquals(2, raw.length);
        assertEquals((byte) 0x81, raw[0]); // bits 0 and 7
        assertEquals((byte) 0x40, raw[1]); // bit 9 -> index 1 of byte 1 (0x40)

        Bitfield parsed = Bitfield.fromBytes(raw, 10);
        assertTrue(parsed.has(0));
        assertTrue(parsed.has(7));
        assertTrue(parsed.has(9));
        assertFalse(parsed.has(8));

        // Corrupt a trailing spare bit (bit 15) and confirm BEP 3 rejection
        byte[] invalidSpare = new byte[]{0x00, 0x01};
        assertThrows(IllegalArgumentException.class, () -> Bitfield.fromBytes(invalidSpare, 10));
    }
}
