package dev.peerswarm;

import dev.peerswarm.bench.BenchmarkRunner;
import dev.peerswarm.core.PeerConfig;
import dev.peerswarm.core.PeerNode;
import dev.peerswarm.core.PeerSnapshot;
import dev.peerswarm.net.PeerAddress;
import dev.peerswarm.torrent.TorrentMeta;
import dev.peerswarm.tracker.UdpTrackerServer;
import dev.peerswarm.ui.SwarmHeatmapRenderer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Command-line entry point for PeerSwarm.
 *
 * Subcommands:
 *   demo           Runs a 10-peer local swarm with asymmetric speeds + 1 rogue peer and live ANSI heatmap.
 *   bench          Executes the full P2P vs HTTP benchmark, Byzantine chaos test, and crash-resume check.
 *   create-torrent Builds a .torrent file (BEP 3 + SHA-256 piece hashes) from a local file.
 *   tracker        Runs a standalone BEP 15 UDP tracker server.
 *   seed           Seeds a local file over TCP while announcing to a UDP tracker.
 *   leech          Downloads/resumes a torrent into an output directory.
 */
public final class SwarmCli {

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            printUsage();
            return;
        }
        String cmd = args[0];
        switch (cmd) {
            case "demo" -> runLiveDemo(args);
            case "bench" -> runBenchmarks(args);
            case "create-torrent" -> createTorrent(args);
            case "tracker" -> runTracker(args);
            case "seed" -> runStandalonePeer(args, true);
            case "leech" -> runStandalonePeer(args, false);
            default -> {
                System.err.println("Unknown command: " + cmd);
                printUsage();
                System.exit(1);
            }
        }
    }

    private static void runLiveDemo(String[] args) throws Exception {
        boolean ansi = !Arrays.asList(args).contains("--no-ansi");
        Path workRoot = Path.of("bench-work", "live-demo");
        BenchmarkRunner.deleteTree(workRoot);
        Files.createDirectories(workRoot);

        // 16 MiB synthetic payload with asymmetric peer links and 1 rogue peer
        Path payload = workRoot.resolve("demo_payload.bin");
        byte[] expectedSha = TorrentMeta.generateSyntheticFile(payload, 16L * 1024 * 1024, 424242L);
        TorrentMeta meta = TorrentMeta.createFromFile(payload, "udp://127.0.0.1", 128 * 1024);

        List<PeerNode> allNodes = new ArrayList<>();
        List<PeerNode> leechers = new ArrayList<>();
        SwarmHeatmapRenderer renderer = new SwarmHeatmapRenderer(32, ansi);

        try (UdpTrackerServer tracker = new UdpTrackerServer(0)) {
            tracker.start();

            PeerNode seed = new PeerNode(meta, PeerConfig.builder("seed-0")
                    .seedFile(payload)
                    .tracker("127.0.0.1", tracker.port())
                    .uploadLimitBytesPerSec(3L * 1024 * 1024)
                    .maxUnchokedPeers(5)
                    .rechokeIntervalMs(800)
                    .build());
            seed.start();
            allNodes.add(seed);

            PeerNode rogue = new PeerNode(meta, PeerConfig.builder("rogue-0")
                    .seedFile(payload)
                    .tracker("127.0.0.1", tracker.port())
                    .uploadLimitBytesPerSec(2L * 1024 * 1024)
                    .corruptBlockProbability(1.0)
                    .build());
            rogue.start();
            allNodes.add(rogue);

            //8 asymmetric leechers ranging from 1.5 MB/s to 4.5 MB/s
            long[] caps = {1_500_000, 2_000_000, 2_500_000, 3_000_000, 3_500_000, 4_000_000, 4_500_000, 2_000_000};
            for (int i = 0; i < caps.length; i++) {
                PeerNode peer = new PeerNode(meta, PeerConfig.builder("peer-" + i)
                        .workDir(workRoot.resolve("peer_" + i))
                        .tracker("127.0.0.1", tracker.port())
                        .uploadLimitBytesPerSec(caps[i])
                        .maxUnchokedPeers(5)
                        .rechokeIntervalMs(800)
                        .build());
                peer.start();
                allNodes.add(peer);
                leechers.add(peer);
            }

            for (PeerNode a : allNodes) {
                for (PeerNode b : allNodes) {
                    if (a != b) {
                        a.connectToPeer(b.localAddress());
                    }
                }
            }

            long t0 = System.nanoTime();
            while (true) {
                List<PeerSnapshot> snaps = new ArrayList<>();
                boolean allDone = true;
                for (PeerNode n : allNodes) {
                    PeerSnapshot s = n.snapshot();
                    snaps.add(s);
                    if (leechers.contains(n) && !s.complete()) {
                        allDone = false;
                    }
                }
                double elapsedSec = (System.nanoTime() - t0) / 1_000_000_000.0;
                System.out.print(renderer.renderFrame("PeerSwarm Live 10-Peer Swarm (Asymmetric + Rogue Injection)", snaps, elapsedSec));
                if (allDone) {
                    break;
                }
                Thread.sleep(250);
            }

            boolean allMatch = true;
            for (PeerNode l : leechers) {
                if (!Arrays.equals(expectedSha, TorrentMeta.sha256File(l.store().dataFile()))) {
                    allMatch = false;
                }
            }
            System.out.println("Final SHA-256 verification across all 8 honest leechers: " + (allMatch ? "100% PASS" : "FAIL"));
            for (PeerNode n : allNodes) {
                n.close();
            }
        } finally {
            for (PeerNode n : allNodes) {
                n.close();
            }
        }
    }

    private static void runBenchmarks(String[] args) throws Exception {
        Path workRoot = Path.of("bench-work", "suite");
        BenchmarkRunner runner = new BenchmarkRunner();
        BenchmarkRunner.BenchmarkReport report = runner.runFullSuite(workRoot);
        System.out.println(BenchmarkRunner.formatReport(report));
    }

    private static void createTorrent(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage: create-torrent <sourceFile> <out.torrent> [pieceSizeKiB]");
            System.exit(1);
        }
        Path src = Path.of(args[1]);
        Path out = Path.of(args[2]);
        int pieceBytes = args.length >= 4 ? Integer.parseInt(args[3]) * 1024 : TorrentMeta.DEFAULT_PIECE_LENGTH;
        TorrentMeta meta = TorrentMeta.createFromFile(src, "udp://127.0.0.1:6969", pieceBytes);
        meta.save(out);
        System.out.println("Wrote " + out + " | infoHash=" + meta.infoHashHex() + " | pieces=" + meta.pieceCount());
    }

    private static void runTracker(String[] args) throws Exception {
        int port = args.length >= 2 ? Integer.parseInt(args[1]) : 6969;
        try (UdpTrackerServer server = new UdpTrackerServer(port)) {
            server.start();
            System.out.println("BEP 15 UDP tracker listening on 127.0.0.1:" + server.port());
            Thread.sleep(Long.MAX_VALUE);
        }
    }

    private static void runStandalonePeer(String[] args, boolean seeder) throws Exception {
        if (args.length < 4) {
            System.err.println("Usage: " + (seeder ? "seed" : "leech")
                    + " <file.torrent> <dataPathOrWorkDir> <trackerPort> [listenPort] [peerHost:peerPort]");
            System.exit(1);
        }
        TorrentMeta meta = TorrentMeta.load(Path.of(args[1]));
        Path path = Path.of(args[2]);
        int trackerPort = Integer.parseInt(args[3]);
        int listenPort = args.length >= 5 ? Integer.parseInt(args[4]) : 0;

        PeerConfig.Builder cfg = PeerConfig.builder((seeder ? "seed-" : "leech-") + listenPort)
                .listenPort(listenPort)
                .tracker("127.0.0.1", trackerPort);
        if (seeder) {
            cfg.seedFile(path);
        } else {
            cfg.workDir(path);
        }

        try (PeerNode node = new PeerNode(meta, cfg.build())) {
            node.start();
            System.out.println("Peer " + node.peerIdAscii() + " listening on 127.0.0.1:" + node.listenPort());
            if (args.length >= 6) {
                String[] hp = args[5].split(":");
                node.connectToPeer(new PeerAddress(hp[0], Integer.parseInt(hp[1])));
            }
            if (seeder) {
                Thread.sleep(Long.MAX_VALUE);
            } else {
                node.awaitCompletion(1, TimeUnit.HOURS);
                System.out.println("Download complete in " + node.elapsedDownloadMillis() + " ms -> " + node.store().dataFile());
            }
        }
    }

    private static void printUsage() {
        System.out.println("""
                PeerSwarm - BitTorrent-Compatible P2P Swarm Engine (Java 21)

                Commands:
                  demo [--no-ansi]   Run a 10-peer local swarm demo with live terminal heatmap
                  bench              Run full throughput, Byzantine chaos, and crash-resume benchmarks
                  create-torrent     Create a .torrent metainfo file from a local file
                  tracker [port]     Start a standalone BEP 15 UDP tracker server
                  seed               Seed a file for a given .torrent
                  leech              Download or resume a .torrent into a target directory
                """);
    }
}
