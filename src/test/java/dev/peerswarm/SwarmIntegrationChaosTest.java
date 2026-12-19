package dev.peerswarm;

import dev.peerswarm.core.PeerConfig;
import dev.peerswarm.core.PeerNode;
import dev.peerswarm.torrent.TorrentMeta;
import dev.peerswarm.tracker.UdpTrackerServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end multi-peer TCP/UDP integration and chaos tests.
 */
class SwarmIntegrationChaosTest {

    @Test
    void multiPeerSwarmCompletesWithExactSha256Match(@TempDir Path tmp) throws Exception {
        Path payload = tmp.resolve("multi.bin");
        byte[] expected = TorrentMeta.generateSyntheticFile(payload, 2 * 1024 * 1024L, 555L);
        TorrentMeta meta = TorrentMeta.createFromFile(payload, "udp://127.0.0.1", 64 * 1024);

        List<PeerNode> nodes = new ArrayList<>();
        List<PeerNode> leechers = new ArrayList<>();
        try (UdpTrackerServer tracker = new UdpTrackerServer(0)) {
            tracker.start();

            PeerNode seeder = new PeerNode(meta, PeerConfig.builder("seed")
                    .seedFile(payload)
                    .tracker("127.0.0.1", tracker.port())
                    .build());
            seeder.start();
            nodes.add(seeder);

            for (int i = 0; i < 4; i++) {
                PeerNode leech = new PeerNode(meta, PeerConfig.builder("leech-" + i)
                        .workDir(tmp.resolve("l" + i))
                        .tracker("127.0.0.1", tracker.port())
                        .build());
                leech.start();
                nodes.add(leech);
                leechers.add(leech);
            }

            // Connect peers via discovered addresses
            for (PeerNode a : nodes) {
                for (PeerNode b : nodes) {
                    if (a != b) {
                        a.connectToPeer(b.localAddress());
                    }
                }
            }

            for (PeerNode l : leechers) {
                assertTrue(l.awaitCompletion(20, TimeUnit.SECONDS), "Leecher timed out: " + l.peerIdAscii());
                assertArrayEquals(expected, TorrentMeta.sha256File(l.store().dataFile()));
            }
        } finally {
            nodes.forEach(PeerNode::close);
        }
    }

    @Test
    void detectsAndBansByzantineRoguePeerWithoutCorruptingOutput(@TempDir Path tmp) throws Exception {
        Path payload = tmp.resolve("byzantine.bin");
        byte[] expected = TorrentMeta.generateSyntheticFile(payload, 1024 * 1024L, 666L);
        TorrentMeta meta = TorrentMeta.createFromFile(payload, "udp://127.0.0.1", 64 * 1024);

        try (UdpTrackerServer tracker = new UdpTrackerServer(0);
             PeerNode honestSeed = new PeerNode(meta, PeerConfig.builder("honest-seed")
                     .seedFile(payload)
                     .tracker("127.0.0.1", tracker.port())
                     .uploadLimitBytesPerSec(2L * 1024 * 1024)
                     .build());
             PeerNode rogueSeed = new PeerNode(meta, PeerConfig.builder("rogue-seed")
                     .seedFile(payload)
                     .tracker("127.0.0.1", tracker.port())
                     .corruptBlockProbability(1.0)
                     .build());
             PeerNode leech = new PeerNode(meta, PeerConfig.builder("honest-leech")
                     .workDir(tmp.resolve("honest-out"))
                     .tracker("127.0.0.1", tracker.port())
                     .strikeBanThreshold(1)
                     .build())) {

            tracker.start();
            honestSeed.start();
            rogueSeed.start();
            leech.start();

            //connect rogue first so corrupt blocks definitely hit the leecher
            leech.connectToPeer(rogueSeed.localAddress());
            Thread.sleep(150);
            leech.connectToPeer(honestSeed.localAddress());

            assertTrue(leech.awaitCompletion(20, TimeUnit.SECONDS));
            assertTrue(leech.corruptPiecesRejected() >= 1, "Expected at least one corrupt piece rejection");
            assertTrue(leech.bannedPeerCount() >= 1, "Expected rogue peer to be banned");
            assertArrayEquals(expected, TorrentMeta.sha256File(leech.store().dataFile()));
        }
    }

    @Test
    void resumesCleanlyAfterAbruptCrashWithZeroRedownloadedPieces(@TempDir Path tmp) throws Exception {
        Path payload = tmp.resolve("crash.bin");
        byte[] expected = TorrentMeta.generateSyntheticFile(payload, 2 * 1024 * 1024L, 777L);
        TorrentMeta meta = TorrentMeta.createFromFile(payload, "udp://127.0.0.1", 64 * 1024);
        Path leechDir = tmp.resolve("victim");

        try (UdpTrackerServer tracker = new UdpTrackerServer(0);
             PeerNode seeder = new PeerNode(meta, PeerConfig.builder("seed")
                     .seedFile(payload)
                     .tracker("127.0.0.1", tracker.port())
                     .uploadLimitBytesPerSec(1_500_000)
                     .build())) {
            tracker.start();
            seeder.start();

            PeerNode firstRun = new PeerNode(meta, PeerConfig.builder("victim-1")
                    .workDir(leechDir)
                    .tracker("127.0.0.1", tracker.port())
                    .build());
            firstRun.start();
            firstRun.connectToPeer(seeder.localAddress());

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (firstRun.store().bitfield().count() < 10 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertTrue(firstRun.store().bitfield().count() >= 10);
            firstRun.simulateAbruptCrash();

            try (PeerNode resumedRun = new PeerNode(meta, PeerConfig.builder("victim-2")
                    .workDir(leechDir)
                    .tracker("127.0.0.1", tracker.port())
                    .verifyOnResume(true)
                    .build())) {
                int resumed = resumedRun.store().resumedPieceCount();
                assertTrue(resumed >= 10, "Expected >= 10 resumed pieces from journal, got " + resumed);

                long remainingBytes = (long) (meta.pieceCount() - resumed) * meta.nominalPieceLength();
                resumedRun.start();
                resumedRun.connectToPeer(seeder.localAddress());
                assertTrue(resumedRun.awaitCompletion(20, TimeUnit.SECONDS));

                //verify no already-verified piece was re-fetched after crash recovery
                assertEquals(remainingBytes, resumedRun.totalBytesDownloaded());
                assertTrue(Arrays.equals(expected, TorrentMeta.sha256File(resumedRun.store().dataFile())));
            }
        }
    }

    @Test
    void toleratesMidTransferPeerChurnAndCompletes(@TempDir Path tmp) throws Exception {
        Path payload = tmp.resolve("churn.bin");
        byte[] expected = TorrentMeta.generateSyntheticFile(payload, 1024 * 1024L, 888L);
        TorrentMeta meta = TorrentMeta.createFromFile(payload, "udp://127.0.0.1", 64 * 1024);

        try (UdpTrackerServer tracker = new UdpTrackerServer(0);
             PeerNode steadySeed = new PeerNode(meta, PeerConfig.builder("steady")
                     .seedFile(payload)
                     .tracker("127.0.0.1", tracker.port())
                     .uploadLimitBytesPerSec(1_000_000)
                     .build());
             PeerNode leech = new PeerNode(meta, PeerConfig.builder("leech")
                     .workDir(tmp.resolve("churn-out"))
                     .tracker("127.0.0.1", tracker.port())
                     .build())) {
            tracker.start();
            steadySeed.start();

            PeerNode flakySeed = new PeerNode(meta, PeerConfig.builder("flaky")
                    .seedFile(payload)
                    .tracker("127.0.0.1", tracker.port())
                    .uploadLimitBytesPerSec(1_000_000)
                    .build());
            flakySeed.start();
            leech.start();

            leech.connectToPeer(flakySeed.localAddress());
            leech.connectToPeer(steadySeed.localAddress());

            //kill one seeder partway through and confirm smooth handoff to the remaining seeder
            Thread.sleep(250);
            flakySeed.simulateAbruptCrash();

            assertTrue(leech.awaitCompletion(20, TimeUnit.SECONDS));
            assertArrayEquals(expected, TorrentMeta.sha256File(leech.store().dataFile()));
        }
    }
}
