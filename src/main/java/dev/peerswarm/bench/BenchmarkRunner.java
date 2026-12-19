package dev.peerswarm.bench;

import dev.peerswarm.core.PeerConfig;
import dev.peerswarm.core.PeerNode;
import dev.peerswarm.core.PeerSnapshot;
import dev.peerswarm.torrent.TorrentMeta;
import dev.peerswarm.tracker.UdpTrackerServer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Reproducible benchmark and chaos verification suite for PeerSwarm.
 *
 * Measures four core properties against real local TCP/UDP sockets and disk I/O:
 * 1. Aggregate throughput scaling: 12-peer P2P swarm vs centralized HTTP fan-out.
 * 2. Byzantine fault tolerance: corrupt-piece rejection, ban latency, and 100% SHA-256 match.
 * 3. Crash-and-resume recovery: abrupt kill mid-transfer with 0 wasted re-downloads.
 * 4. Peak heap footprint across active peers.
 */
public final class BenchmarkRunner {

    public record BenchmarkReport(
            int leecherCount,
            long payloadBytes,
            long perPeerCapBytesPerSec,
            double httpAggregateMbps,
            long httpElapsedMs,
            long httpP99Ms,
            double p2pAggregateMbps,
            long p2pElapsedMs,
            long p2pP99Ms,
            double speedupRatio,
            boolean allHonestHashesValid,
            int totalCorruptRejected,
            long medianBanDetectionMs,
            int crashResumedPieces,
            long crashWasteBytes,
            boolean crashFinalHashValid,
            double peakHeapMbPerPeer
    ) {}

    public BenchmarkReport runFullSuite(Path workRoot) throws Exception {
        deleteTree(workRoot);
        Files.createDirectories(workRoot);

        // 12 MiB payload, 128 KiB pieces (96 pieces), 12 leechers, 4 MB/s per-node upload cap
        int leecherCount = 12;
        long payloadBytes = 12L * 1024 * 1024;
        int pieceLength = 128 * 1024;
        long uploadCapBytesPerSec = 4L * 1024 * 1024;

        Path payloadFile = workRoot.resolve("payload.bin");
        byte[] expectedSha256 = TorrentMeta.generateSyntheticFile(payloadFile, payloadBytes, 20261219L);
        TorrentMeta meta = TorrentMeta.createFromFile(payloadFile, "udp://127.0.0.1", pieceLength);

        // 1. Centralized HTTP/1.1 single-server fan-out baseline (exact same 4 MB/s upload cap)
        CentralizedHttpBaseline.HttpBenchmarkResult httpRes;
        try (CentralizedHttpBaseline http = new CentralizedHttpBaseline(payloadFile, uploadCapBytesPerSec)) {
            httpRes = http.runFanout(leecherCount, workRoot.resolve("http_out"));
        }

        // 2. PeerSwarm 12-leecher P2P throughput benchmark (1 initial seeder + 12 leechers)
        P2pRunResult p2pRes = runSwarmTransfer(
                meta,
                payloadFile,
                expectedSha256,
                workRoot.resolve("p2p_scale"),
                leecherCount,
                0,
                uploadCapBytesPerSec
        );

        // 3. Adversarial Byzantine chaos test (1 seeder + 10 honest leechers + 2 rogue peers)
        P2pRunResult chaosRes = runSwarmTransfer(
                meta,
                payloadFile,
                expectedSha256,
                workRoot.resolve("p2p_chaos"),
                10,
                2,
                uploadCapBytesPerSec
        );

        // 4. Abrupt crash (kill -9 simulation) + journal resume test
        CrashResumeResult crashRes = runCrashResumeTest(meta, payloadFile, expectedSha256, workRoot.resolve("p2p_crash"));

        double speedup = p2pRes.aggregateMbps / Math.max(0.01, httpRes.aggregateThroughputMbps());
        return new BenchmarkReport(
                leecherCount,
                payloadBytes,
                uploadCapBytesPerSec,
                httpRes.aggregateThroughputMbps(),
                httpRes.elapsedMs(),
                httpRes.p99ClientMs(),
                p2pRes.aggregateMbps,
                p2pRes.elapsedMs,
                p2pRes.p99Ms,
                speedup,
                p2pRes.allHashesValid && chaosRes.allHashesValid,
                chaosRes.totalCorruptRejected,
                chaosRes.medianBanMs,
                crashRes.resumedPieces,
                crashRes.wastedBytes,
                crashRes.finalHashValid,
                p2pRes.peakHeapMbPerPeer
        );
    }

    private record P2pRunResult(
            long elapsedMs,
            double aggregateMbps,
            long p99Ms,
            boolean allHashesValid,
            int totalCorruptRejected,
            long medianBanMs,
            double peakHeapMbPerPeer
    ) {}

    private P2pRunResult runSwarmTransfer(
            TorrentMeta meta,
            Path payloadFile,
            byte[] expectedSha256,
            Path runDir,
            int honestLeechers,
            int rogueSeeders,
            long uploadCapBytesPerSec
    ) throws Exception {
        Files.createDirectories(runDir);
        List<PeerNode> allNodes = new ArrayList<>();
        List<PeerNode> leechers = new ArrayList<>();

        try (UdpTrackerServer tracker = new UdpTrackerServer(0)) {
            tracker.start();

            // Primary honest seeder
            PeerNode seeder = new PeerNode(meta, PeerConfig.builder("seed-0")
                    .seedFile(payloadFile)
                    .tracker("127.0.0.1", tracker.port())
                    .uploadLimitBytesPerSec(uploadCapBytesPerSec)
                    .maxUnchokedPeers(6)
                    .rechokeIntervalMs(600)
                    .build());
            seeder.start();
            allNodes.add(seeder);

            // Optional rogue seeders injecting bit-flipped blocks on every reply
            for (int r = 0; r < rogueSeeders; r++) {
                PeerNode rogue = new PeerNode(meta, PeerConfig.builder("rogue-" + r)
                        .seedFile(payloadFile)
                        .tracker("127.0.0.1", tracker.port())
                        .uploadLimitBytesPerSec(uploadCapBytesPerSec)
                        .corruptBlockProbability(1.0)
                        .maxUnchokedPeers(8)
                        .build());
                rogue.start();
                allNodes.add(rogue);
            }

            // Honest leechers
            for (int i = 0; i < honestLeechers; i++) {
                PeerNode leech = new PeerNode(meta, PeerConfig.builder("peer-" + i)
                        .workDir(runDir.resolve("peer_" + i))
                        .tracker("127.0.0.1", tracker.port())
                        .uploadLimitBytesPerSec(uploadCapBytesPerSec)
                        .maxUnchokedPeers(6)
                        .rechokeIntervalMs(600)
                        .strikeBanThreshold(1)
                        .build());
                leech.start();
                allNodes.add(leech);
                leechers.add(leech);
            }

            // Connect full initial mesh hints so benchmarks measure steady-state transfer, not tracker poll wait
            for (PeerNode a : allNodes) {
                for (PeerNode b : allNodes) {
                    if (a != b) {
                        a.connectToPeer(b.localAddress());
                    }
                }
            }

            long t0 = System.nanoTime();
            long peakUsedHeapBytes = 0;
            Runtime rt = Runtime.getRuntime();
            while (true) {
                long used = rt.totalMemory() - rt.freeMemory();
                if (used > peakUsedHeapBytes) {
                    peakUsedHeapBytes = used;
                }
                boolean allDone = true;
                for (PeerNode l : leechers) {
                    if (!l.store().bitfield().isComplete()) {
                        allDone = false;
                        break;
                    }
                }
                if (allDone) {
                    break;
                }
                if (TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - t0) > 120) {
                    throw new IllegalStateException("Swarm benchmark timed out before all leechers finished");
                }
                Thread.sleep(40);
            }
            long elapsedMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0));

            List<Long> latencies = new ArrayList<>();
            List<Long> banLatencies = new ArrayList<>();
            int corruptTotal = 0;
            boolean hashesOk = true;
            for (PeerNode l : leechers) {
                latencies.add(l.elapsedDownloadMillis());
                PeerSnapshot snap = l.snapshot();
                corruptTotal += snap.corruptPiecesRejected();
                if (snap.firstBanDetectionMs() > 0) {
                    banLatencies.add(snap.firstBanDetectionMs());
                }
                byte[] actualHash = TorrentMeta.sha256File(l.store().dataFile());
                if (!Arrays.equals(expectedSha256, actualHash)) {
                    hashesOk = false;
                }
            }
            latencies.sort(Long::compareTo);
            int p99Idx=Math.min(latencies.size() - 1, (int) Math.ceil(latencies.size() * 0.99) - 1);
            long p99Ms = latencies.get(p99Idx);

            long medianBanMs = 0;
            if (!banLatencies.isEmpty()) {
                banLatencies.sort(Long::compareTo);
                medianBanMs = banLatencies.get(banLatencies.size() / 2);
            }

            double totalMb = (honestLeechers * (double) meta.fileLength()) / (1024.0 * 1024.0);
            double aggMbps = totalMb / (elapsedMs / 1000.0);
            double peakHeapPerPeerMb = (peakUsedHeapBytes / (1024.0 * 1024.0)) / Math.max(1, allNodes.size());

            // Close peers while tracker is still up so EVENT_STOPPED completes immediately
            for (PeerNode node : allNodes) {
                node.close();
            }
            return new P2pRunResult(elapsedMs, aggMbps, p99Ms, hashesOk, corruptTotal, medianBanMs, peakHeapPerPeerMb);
        } finally {
            //close peers before tracker shuts down if any path exits early
            for (PeerNode node : allNodes) {
                node.close();
            }
        }
    }

    private record CrashResumeResult(int resumedPieces, long wastedBytes, boolean finalHashValid) {}

    private CrashResumeResult runCrashResumeTest(
            TorrentMeta meta,
            Path payloadFile,
            byte[] expectedSha256,
            Path runDir
    ) throws Exception {
        Files.createDirectories(runDir);
        Path victimDir = runDir.resolve("victim");
        try (UdpTrackerServer tracker = new UdpTrackerServer(0);
             PeerNode seeder = new PeerNode(meta, PeerConfig.builder("crash-seed")
                     .seedFile(payloadFile)
                     .tracker("127.0.0.1", tracker.port())
                     .uploadLimitBytesPerSec(3L * 1024 * 1024)
                     .build())) {
            tracker.start();
            seeder.start();

            // Phase 1: run until ~45% complete, then simulate abrupt kill -9 crash
            PeerNode victim1 = new PeerNode(meta, PeerConfig.builder("victim-1")
                    .workDir(victimDir)
                    .tracker("127.0.0.1", tracker.port())
                    .build());
            victim1.start();
            victim1.connectToPeer(seeder.localAddress());

            int targetCrashPieces = Math.max(4, (int) (meta.pieceCount() * 0.45));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (victim1.store().bitfield().count() < targetCrashPieces && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            victim1.simulateAbruptCrash();

            // Phase 2: cold restart on the same directory, verify zero re-downloaded verified pieces
            try (PeerNode victim2 = new PeerNode(meta, PeerConfig.builder("victim-2")
                    .workDir(victimDir)
                    .tracker("127.0.0.1", tracker.port())
                    .verifyOnResume(true)
                    .build())) {
                int resumed = victim2.store().resumedPieceCount();
                long remainingExpectedBytes = 0;
                for (int i = 0; i < meta.pieceCount(); i++) {
                    if (!victim2.store().bitfield().has(i)) {
                        remainingExpectedBytes += meta.pieceLength(i);
                    }
                }
                victim2.start();
                victim2.connectToPeer(seeder.localAddress());
                if (!victim2.awaitCompletion(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Resumed peer did not complete in time");
                }
                long downloadedAfterResume = victim2.totalBytesDownloaded();
                long wasted = Math.max(0L, downloadedAfterResume - remainingExpectedBytes);
                boolean hashMatch = Arrays.equals(expectedSha256, TorrentMeta.sha256File(victim2.store().dataFile()));
                return new CrashResumeResult(resumed, wasted, hashMatch);
            }
        }
    }

    public static String formatReport(BenchmarkReport r) {
        return String.format(Locale.US, """
                ========================================================================
                PeerSwarm Benchmark & Chaos Report
                ========================================================================
                Payload:                  %.1f MiB (%d leechers, %.1f MB/s upload cap/node)
                ------------------------------------------------------------------------
                [1] Throughput Scaling (PeerSwarm P2P vs Centralized HTTP/1.1 Fan-out)
                    Centralized HTTP:     %.2f MB/s aggregate | %d ms total | %d ms p99
                    PeerSwarm P2P:        %.2f MB/s aggregate | %d ms total | %d ms p99
                    Speedup:              %.2fx higher aggregate throughput
                    Peak Heap / Peer:     %.2f MB (shared-JVM sampled ceiling)
                ------------------------------------------------------------------------
                [2] Adversarial / Byzantine Chaos (10 Honest Leechers + 2 Rogue Peers)
                    100%% SHA-256 Match:   %s
                    Corrupt Pieces Caught:%d
                    Median Ban Latency:   %d ms
                ------------------------------------------------------------------------
                [3] Abrupt Crash & Resume (Simulated kill -9 Mid-Download)
                    Verified Resumed:     %d pieces recovered from CRC32 journal
                    Re-downloaded Waste:  %d bytes
                    Final SHA-256 Match:  %s
                ========================================================================
                """,
                r.payloadBytes() / (1024.0 * 1024.0),
                r.leecherCount(),
                r.perPeerCapBytesPerSec() / (1024.0 * 1024.0),
                r.httpAggregateMbps(),
                r.httpElapsedMs(),
                r.httpP99Ms(),
                r.p2pAggregateMbps(),
                r.p2pElapsedMs(),
                r.p2pP99Ms(),
                r.speedupRatio(),
                r.peakHeapMbPerPeer(),
                r.allHonestHashesValid() ? "PASS" : "FAIL",
                r.totalCorruptRejected(),
                r.medianBanDetectionMs(),
                r.crashResumedPieces(),
                r.crashWasteBytes(),
                r.crashFinalHashValid() ? "PASS" : "FAIL"
        );
    }

    public static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        }
    }
}
