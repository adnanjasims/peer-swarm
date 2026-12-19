package dev.peerswarm;

import dev.peerswarm.core.ChokingManager;
import dev.peerswarm.core.PieceSelector;
import dev.peerswarm.storage.Bitfield;
import dev.peerswarm.torrent.TorrentMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class SchedulingAndChokingTest {

    @Test
    void rarestFirstSelectsLowestAvailabilityPiece(@TempDir Path tmp) throws Exception {
        Path file = tmp.resolve("rare.bin");
        TorrentMeta.generateSyntheticFile(file, 8 * 32_768L, 77L);
        TorrentMeta meta = TorrentMeta.createFromFile(file, "udp://127.0.0.1:6969", 32_768);

        Bitfield local = new Bitfield(meta.pieceCount());
        local.set(0); //already have 1 piece so selector exits random-first into rarest-first

        PieceSelector selector = new PieceSelector(meta, local, 16_384, 2);

        // 3 peers have everything except piece 5; only 1 peer has piece 5
        Bitfield common = Bitfield.full(meta.pieceCount());
        common.clear(5);
        Bitfield full = Bitfield.full(meta.pieceCount());

        selector.addPeerBitfield(common);
        selector.addPeerBitfield(common);
        selector.addPeerBitfield(common);
        selector.addPeerBitfield(full);

        assertEquals(5, selector.selectNextPieceIndex(full));
    }

    @Test
    void endgameAllowsDuplicateRequestAndReturnsCancelPeer(@TempDir Path tmp) throws Exception {
        Path file = tmp.resolve("endgame.bin");
        TorrentMeta.generateSyntheticFile(file, 2 * 32_768L, 88L);
        TorrentMeta meta = TorrentMeta.createFromFile(file, "udp://127.0.0.1:6969", 32_768);

        Bitfield local = new Bitfield(meta.pieceCount());
        local.set(0); // 1 missing piece -> strictly inside endgame threshold (4)
        Bitfield remote = Bitfield.full(meta.pieceCount());

        PieceSelector selector = new PieceSelector(meta, local, 16_384, 4);
        selector.addPeerBitfield(remote);
        assertTrue(selector.isEndgame());

        // Peer A grabs both 16 KiB blocks of piece 1
        PieceSelector.BlockRequest a0 = selector.nextBlockForPeer("peerA", remote);
        PieceSelector.BlockRequest a1 = selector.nextBlockForPeer("peerA", remote);
        assertNotNull(a0);
        assertNotNull(a1);
        assertFalse(a0.endgameDuplicate());

        // Peer B enters endgame and duplicates block 0
        PieceSelector.BlockRequest b0 = selector.nextBlockForPeer("peerB", remote);
        assertNotNull(b0);
        assertEquals(a0.pieceIndex(), b0.pieceIndex());
        assertEquals(a0.begin(), b0.begin());
        assertTrue(b0.endgameDuplicate());

        // Peer B delivers first -> selector must tell PeerNode to CANCEL peerA
        PieceSelector.BlockArrivalResult arrival = selector.onBlockReceived("peerB", b0.pieceIndex(), b0.begin(), new byte[b0.length()]);
        assertTrue(arrival.accepted());
        assertTrue(arrival.peersToCancel().contains("peerA"));
    }

    @Test
    void releasePeerInflightImmediatelyFreesBlocksForOtherPeers(@TempDir Path tmp) throws Exception {
        Path file = tmp.resolve("release.bin");
        TorrentMeta.generateSyntheticFile(file, 32_768L, 19L);
        TorrentMeta meta = TorrentMeta.createFromFile(file, "udp://127.0.0.1:6969", 32_768);

        Bitfield local = new Bitfield(1);
        Bitfield remote = Bitfield.full(1);
        //endgame threshold 0 disables duplicate requests so we test clean handoff
        PieceSelector selector = new PieceSelector(meta, local, 16_384, 0);
        selector.addPeerBitfield(remote);

        assertNotNull(selector.nextBlockForPeer("slowPeer", remote));
        assertNotNull(selector.nextBlockForPeer("slowPeer", remote));
        assertNull(selector.nextBlockForPeer("fastPeer", remote));

        selector.releasePeerInflight("slowPeer");
        PieceSelector.BlockRequest handedOff = selector.nextBlockForPeer("fastPeer", remote);
        assertNotNull(handedOff);
        assertEquals(0, handedOff.pieceIndex());
    }

    @Test
    void titForTatUnchokesTopUploadersPlusOneOptimisticSlot() {
        ChokingManager cm = new ChokingManager(3); // 2 regular + 1 optimistic
        List<ChokingManager.PeerMetrics> peers = List.of(
                new ChokingManager.PeerMetrics("p-fast-1", true, 9_000_000, 0),
                new ChokingManager.PeerMetrics("p-fast-2", true, 7_000_000, 0),
                new ChokingManager.PeerMetrics("p-slow-3", true, 500_000, 0),
                new ChokingManager.PeerMetrics("p-new-4", true, 0, 0),
                new ChokingManager.PeerMetrics("p-uninterested", false, 50_000_000, 0)
        );

        Set<String> winners = cm.selectUnchoked(peers, false);
        assertEquals(3, winners.size());
        assertTrue(winners.contains("p-fast-1"));
        assertTrue(winners.contains("p-fast-2"));
        assertFalse(winners.contains("p-uninterested"));
        assertNotNull(cm.currentOptimisticPeerId());
        assertTrue(winners.contains(cm.currentOptimisticPeerId()));
    }
}
