package dev.peerswarm.core;

import dev.peerswarm.storage.Bitfield;

import java.util.BitSet;

/**
 * Point-in-time telemetry snapshot of a PeerNode for live TUI rendering and benchmarks.
 */
public record PeerSnapshot(
        String peerLabel,
        String peerId,
        int listenPort,
        String role,
        int completedPieces,
        int totalPieces,
        int resumedPieces,
        long bytesDownloaded,
        long bytesUploaded,
        double downloadMbps,
        double uploadMbps,
        int connectedPeers,
        int bannedPeers,
        int corruptPiecesRejected,
        long firstBanDetectionMs,
        Bitfield bitfield,
        BitSet inFlightPieces,
        boolean complete
) {
    public double progressPercent() {
        return totalPieces == 0 ? 100.0 : (100.0 * completedPieces) / totalPieces;
    }
}
