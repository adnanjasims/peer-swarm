package dev.peerswarm.ui;

import dev.peerswarm.core.PeerSnapshot;
import dev.peerswarm.storage.Bitfield;

import java.util.BitSet;
import java.util.List;
import java.util.Locale;

/**
 * Renders a live ANSI terminal heatmap showing per-peer piece propagation,
 * throughput, and rogue-peer rejection stats across the local swarm.
 */
public final class SwarmHeatmapRenderer {

    private static final String RESET = "\u001B[0m";
    private static final String GREEN = "\u001B[32m";
    private static final String YELLOW = "\u001B[33m";
    private static final String RED = "\u001B[31m";
    private static final String CYAN = "\u001B[36m";
    private static final String DIM = "\u001B[2m";

    private final int heatmapWidth;
    private final boolean ansiEnabled;

    public SwarmHeatmapRenderer(int heatmapWidth, boolean ansiEnabled) {
        this.heatmapWidth = Math.max(16, heatmapWidth);
        this.ansiEnabled = ansiEnabled;
    }

    public String renderFrame(String title, List<PeerSnapshot> snapshots, double elapsedSec) {
        StringBuilder sb = new StringBuilder(2048);
        if (ansiEnabled) {
            //home cursor and clear screen for flicker-free live refresh
            sb.append("\u001B[H\u001B[2J");
        }
        double totalDl = 0.0;
        double totalUl = 0.0;
        int totalCorrupt = 0;
        int totalBans = 0;
        for (PeerSnapshot s : snapshots) {
            totalDl += s.downloadMbps();
            totalUl += s.uploadMbps();
            totalCorrupt += s.corruptPiecesRejected();
            totalBans += s.bannedPeers();
        }

        sb.append(color(CYAN, "=== " + title + " ===")).append('\n');
        sb.append(String.format(
                Locale.US,
                "Elapsed: %.1fs | Swarm DL: %.2f MB/s | Swarm UL: %.2f MB/s | Corrupt Rejected: %d | Peer Bans: %d%n",
                elapsedSec, totalDl, totalUl, totalCorrupt, totalBans
        ));
        sb.append("Legend: ")
                .append(color(GREEN, "#")).append(" verified  ")
                .append(color(YELLOW, "+")).append(" in-flight  ")
                .append(color(DIM, ".")).append(" missing\n");
        sb.append("--------------------------------------------------------------------------------------------------\n");
        sb.append(String.format(
                Locale.US,
                "%-10s %-5s %6s  %-32s  %8s %8s %5s %4s%n",
                "PEER", "ROLE", "PROG", "PIECE HEATMAP", "DL MB/s", "UL MB/s", "CONN", "BAN"
        ));

        for (PeerSnapshot s : snapshots) {
            String roleColored = switch (s.role()) {
                case "SEED", "DONE" -> color(GREEN, String.format("%-5s", s.role()));
                case "ROGUE" -> color(RED, String.format("%-5s", s.role()));
                default -> color(YELLOW, String.format("%-5s", s.role()));
            };
            String map = buildPieceHeatmap(s.bitfield(), s.inFlightPieces(), s.totalPieces());
            sb.append(String.format(
                    Locale.US,
                    "%-10s %s %5.1f%%  %s  %8.2f %8.2f %5d %4d%n",
                    s.peerLabel(),
                    roleColored,
                    s.progressPercent(),
                    map,
                    s.downloadMbps(),
                    s.uploadMbps(),
                    s.connectedPeers(),
                    s.bannedPeers()
            ));
        }
        sb.append("--------------------------------------------------------------------------------------------------\n");
        return sb.toString();
    }

    private String buildPieceHeatmap(Bitfield bf, BitSet inFlight, int totalPieces) {
        StringBuilder bar = new StringBuilder(heatmapWidth * 4);
        int width=Math.min(heatmapWidth, Math.max(1, totalPieces));
        for (int col = 0; col < width; col++) {
            int startPiece = (int) ((long) col * totalPieces / width);
            int endPiece = Math.max(startPiece + 1, (int) ((long) (col + 1) * totalPieces / width));
            int verified = 0;
            boolean anyInFlight = false;
            int span = endPiece - startPiece;
            for (int p = startPiece; p < endPiece; p++) {
                if (bf.has(p)) {
                    verified++;
                } else if (inFlight != null && inFlight.get(p)) {
                    anyInFlight = true;
                }
            }
            if (verified == span) {
                bar.append(color(GREEN, "#"));
            } else if (verified > 0 || anyInFlight) {
                bar.append(color(YELLOW, "+"));
            } else {
                bar.append(color(DIM, "."));
            }
        }
        for (int pad = width; pad < heatmapWidth; pad++) {
            bar.append(' ');
        }
        return bar.toString();
    }

    private String color(String code, String text) {
        if (!ansiEnabled) {
            return text;
        }
        return code + text + RESET;
    }
}
