package dev.peerswarm;

import dev.peerswarm.bencode.Bencode;
import dev.peerswarm.torrent.TorrentMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class BencodeAndTorrentTest {

    @Test
    void encodesAndDecodesPrimitivesAndNestedStructures() {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("z_key", 42L);
        map.put("a_key", List.of("hello", -7L, new byte[]{0x00, (byte) 0xFF, 0x10}));

        byte[] encoded = Bencode.encode(map);
        //BEP 3 dictates dictionary keys must appear in lexicographical order
        String asText = new String(encoded, StandardCharsets.ISO_8859_1);
        assertTrue(asText.indexOf("a_key") < asText.indexOf("z_key"));

        Map<String, Object> decoded = Bencode.asDict(Bencode.decode(encoded));
        assertEquals(42L, Bencode.asLong(decoded.get("z_key")));
        @SuppressWarnings("unchecked")
        List<Object> list = (List<Object>) decoded.get("a_key");
        assertEquals("hello", Bencode.asString(list.get(0)));
        assertEquals(-7L, Bencode.asLong(list.get(1)));
        assertArrayEquals(new byte[]{0x00, (byte) 0xFF, 0x10}, Bencode.asBytes(list.get(2)));
    }

    @Test
    void rejectsMalformedBencodeIntegers() {
        assertThrows(IllegalArgumentException.class, () -> Bencode.decode("i-0e".getBytes(StandardCharsets.US_ASCII)));
        assertThrows(IllegalArgumentException.class, () -> Bencode.decode("i03e".getBytes(StandardCharsets.US_ASCII)));
        assertThrows(IllegalArgumentException.class, () -> Bencode.decode("i12".getBytes(StandardCharsets.US_ASCII)));
        assertThrows(IllegalArgumentException.class, () -> Bencode.decode("5:abc".getBytes(StandardCharsets.US_ASCII)));
    }

    @Test
    void createsSavesAndReloadsTorrentWithSha256Integrity(@TempDir Path tmp) throws Exception {
        Path payload = tmp.resolve("sample.bin");
        TorrentMeta.generateSyntheticFile(payload, 300_000, 991L);

        TorrentMeta created = TorrentMeta.createFromFile(payload, "udp://127.0.0.1:6969", 65_536);
        assertEquals(5, created.pieceCount());
        assertEquals(300_000L, created.fileLength());
        assertEquals(300_000 - 4 * 65_536, created.pieceLength(4));
        assertTrue(created.hasSha256Hashes());

        Path torrentFile = tmp.resolve("sample.torrent");
        created.save(torrentFile);
        TorrentMeta reloaded = TorrentMeta.load(torrentFile);

        assertArrayEquals(created.infoHash(), reloaded.infoHash());
        assertEquals(created.pieceCount(), reloaded.pieceCount());
        assertEquals(created.announce(), reloaded.announce());
        assertEquals(created.fileName(), reloaded.fileName());
    }

    @Test
    void pieceVerificationCatchesSingleBitFlip(@TempDir Path tmp) throws Exception {
        Path payload = tmp.resolve("flip.bin");
        TorrentMeta.generateSyntheticFile(payload, 131_072, 123L);
        TorrentMeta meta = TorrentMeta.createFromFile(payload, "udp://127.0.0.1:6969", 65_536);

        byte[] raw = java.nio.file.Files.readAllBytes(payload);
        byte[] piece0 = new byte[65_536];
        System.arraycopy(raw, 0, piece0, 0, piece0.length);
        assertTrue(meta.verifyPiece(0, piece0));

        //flip one single bit and verify SHA-256 catches it
        piece0[1234] ^= 0x01;
        assertFalse(meta.verifyPiece(0, piece0));
    }
}
