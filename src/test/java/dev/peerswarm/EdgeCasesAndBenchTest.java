package dev.peerswarm;

import dev.peerswarm.bencode.Bencode;
import dev.peerswarm.bench.CentralizedHttpBaseline;
import dev.peerswarm.core.PeerConfig;
import dev.peerswarm.core.PeerSnapshot;
import dev.peerswarm.protocol.PeerMessage;
import dev.peerswarm.protocol.WireCodec;
import dev.peerswarm.storage.Bitfield;
import dev.peerswarm.torrent.TorrentMeta;
import dev.peerswarm.ui.SwarmHeatmapRenderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class EdgeCasesAndBenchTest {

    @Test
    void extractsExactRawInfoSliceFromNestedDictionary() {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("name", "nested.bin");
        info.put("length", 1024L);
        info.put("tags", List.of("v1", "sha256"));

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("announce", "udp://127.0.0.1:6969");
        root.put("info", info);

        byte[] full = Bencode.encode(root);
        byte[] extracted = Bencode.extractRawDictValue(full, "info");
        assertArrayEquals(Bencode.encode(info), extracted);
    }

    @Test
    void handlesSingleByteTailPieceLength(@TempDir Path tmp) throws Exception {
        Path p = tmp.resolve("odd.bin");
        TorrentMeta.generateSyntheticFile(p, 65_537L, 11L);
        TorrentMeta meta = TorrentMeta.createFromFile(p, "udp://127.0.0.1:6969", 32_768);
        assertEquals(3, meta.pieceCount());
        assertEquals(32_768, meta.pieceLength(0));
        assertEquals(32_768, meta.pieceLength(1));
        assertEquals(1, meta.pieceLength(2));
    }

    @Test
    void unknownExtensionMessageDoesNotBreakWireFraming() throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        //unknown extension ID 20 with 4 payload bytes followed by a valid HAVE(9)
        dos.writeInt(5);
        dos.writeByte(20);
        dos.writeInt(0xDEADBEEF);
        WireCodec.writeMessage(dos, PeerMessage.have(9));

        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(baos.toByteArray()));
        PeerMessage first = WireCodec.readMessage(dis);
        assertEquals(PeerMessage.Type.KEEP_ALIVE, first.type());
        PeerMessage second = WireCodec.readMessage(dis);
        assertEquals(PeerMessage.Type.HAVE, second.type());
        assertEquals(9, second.pieceIndex());
    }

    @Test
    void centralizedHttpBaselineTransfersExactPayloadToAllClients(@TempDir Path tmp) throws Exception {
        Path payload = tmp.resolve("http_src.bin");
        byte[] expected = TorrentMeta.generateSyntheticFile(payload, 512 * 1024L, 321L);
        Path outDir = tmp.resolve("http_dl");

        try (CentralizedHttpBaseline baseline = new CentralizedHttpBaseline(payload, 8L * 1024 * 1024)) {
            CentralizedHttpBaseline.HttpBenchmarkResult res = baseline.runFanout(4, outDir);
            assertEquals(4, res.clientCount());
            assertTrue(res.aggregateThroughputMbps() > 0.0);
            for (int i=0; i < 4; i++) {
                assertArrayEquals(expected, TorrentMeta.sha256File(outDir.resolve("http_client_" + i + ".bin")));
            }
        }
    }

    @Test
    void heatmapRendererOutputsProgressAndStats() {
        Bitfield bf = new Bitfield(8);
        bf.set(0);
        bf.set(1);
        bf.set(2);
        bf.set(3);
        BitSet inflight = new BitSet(8);
        inflight.set(4);

        PeerSnapshot snap = new PeerSnapshot(
                "peer-0", "-PS0100-peer-0000000", 6881, "LEECH",
                4, 8, 0, 512_000, 128_000, 3.5, 1.2,
                5, 1, 2, 4, bf, inflight, false
        );

        SwarmHeatmapRenderer renderer = new SwarmHeatmapRenderer(16, false);
        String frame = renderer.renderFrame("Test Swarm", List.of(snap), 1.5);
        assertTrue(frame.contains("peer-0"));
        assertTrue(frame.contains("50.0%"));
        assertTrue(frame.contains("Corrupt Rejected: 2"));
        assertTrue(frame.contains("Peer Bans: 1"));
    }

    @Test
    void peerConfigRejectsMissingDirectories() {
        assertThrows(IllegalStateException.class, () -> PeerConfig.builder("broken").build());
    }
}
