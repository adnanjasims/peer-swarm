package dev.peerswarm.core;

import dev.peerswarm.storage.Bitfield;
import dev.peerswarm.torrent.TorrentMeta;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Coordinates piece and 16 KiB sub-block scheduling across all peer sessions.
 *
 * Implements three classic BitTorrent strategies:
 * 1. Random-First for the opening piece so a brand-new leecher gets a tradeable
 *    piece quickly and avoids stampeding piece 0.
 * 2. Rarest-First with random tie-breaking across equal availability counts to
 *    maximize swarm piece diversity and prevent last-piece bottlenecks.
 * 3. Endgame Mode once remaining unverified pieces drop below the threshold,
 *    allowing duplicate block requests across peers and returning cancellation
 *    targets the moment any peer completes a block first.
 */
public final class PieceSelector {

    public static final int DEFAULT_ENDGAME_THRESHOLD = 4;
    private static final long REQUEST_TIMEOUT_NANOS = 3_000_000_000L;

    public record BlockRequest(int pieceIndex, int begin, int length, boolean endgameDuplicate) {}

    public record BlockArrivalResult(
            boolean accepted,
            boolean pieceCompleted,
            byte[] completedPieceBytes,
            Set<String> contributingPeerIds,
            Set<String> peersToCancel
    ) {}

    private static final class PieceBuffer {
        final int pieceIndex;
        final int pieceLen;
        final int blockSize;
        final int blockCount;
        final byte[] data;
        final boolean[] received;
        final long[] requestedAtNanos;
        final List<Set<String>> inflightPeers;
        final Set<String> contributors = new HashSet<>();
        String ownerPeerId = null;
        int receivedCount = 0;

        PieceBuffer(int pieceIndex, int pieceLen, int blockSize) {
            this.pieceIndex = pieceIndex;
            this.pieceLen = pieceLen;
            this.blockSize = blockSize;
            this.blockCount = (pieceLen + blockSize - 1) / blockSize;
            this.data = new byte[pieceLen];
            this.received = new boolean[blockCount];
            this.requestedAtNanos = new long[blockCount];
            this.inflightPeers = new ArrayList<>(blockCount);
            for (int i = 0; i < blockCount; i++) {
                inflightPeers.add(new HashSet<>());
            }
        }

        int blockLength(int blockIdx) {
            int begin = blockIdx * blockSize;
            return Math.min(blockSize, pieceLen - begin);
        }
    }

    private final TorrentMeta meta;
    private final Bitfield localBitfield;
    private final int blockSize;
    private final int endgameThreshold;
    private final int[] availability;
    private final Map<Integer, PieceBuffer> activePieces = new HashMap<>();

    public PieceSelector(TorrentMeta meta, Bitfield localBitfield) {
        this(meta, localBitfield, TorrentMeta.DEFAULT_BLOCK_SIZE, DEFAULT_ENDGAME_THRESHOLD);
    }

    public PieceSelector(TorrentMeta meta, Bitfield localBitfield, int blockSize, int endgameThreshold) {
        this.meta = meta;
        this.localBitfield = localBitfield;
        this.blockSize = blockSize;
        this.endgameThreshold = endgameThreshold;
        this.availability = new int[meta.pieceCount()];
    }

    public synchronized void addPeerBitfield(Bitfield remote) {
        for (int i = 0; i < meta.pieceCount(); i++) {
            if (remote.has(i)) {
                availability[i]++;
            }
        }
    }

    public synchronized void removePeerBitfield(Bitfield remote) {
        for (int i = 0; i < meta.pieceCount(); i++) {
            if (remote.has(i) && availability[i] > 0) {
                availability[i]--;
            }
        }
    }

    public synchronized void recordPeerHave(int pieceIndex) {
        if (pieceIndex >= 0 && pieceIndex < availability.length) {
            availability[pieceIndex]++;
        }
    }

    public synchronized boolean isEndgame() {
        return localBitfield.missingCount() > 0 && localBitfield.missingCount() <= endgameThreshold;
    }

    public synchronized boolean isInterestedIn(Bitfield remote) {
        if (remote == null || localBitfield.isComplete()) {
            return false;
        }
        for (int i = 0; i < meta.pieceCount(); i++) {
            if (!localBitfield.has(i) && remote.has(i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Selects the next 16 KiB block to request from a specific peer, honoring
     * in-progress piece completion first, then random-first / rarest-first, and
     * endgame duplicate requests near completion.
     */
    public synchronized BlockRequest nextBlockForPeer(String peerId, Bitfield remoteBitfield) {
        if (remoteBitfield == null || localBitfield.isComplete()) {
            return null;
        }
        long now = System.nanoTime();
        boolean endgame = isEndgame();

        // First: keep finishing already-started pieces so verified pieces unlock fast for upload
        List<PieceBuffer> started = new ArrayList<>(activePieces.values());
        //sort partially completed pieces so the most-complete piece finishes earliest
        started.sort((a, b) -> Integer.compare(b.receivedCount, a.receivedCount));
        for (PieceBuffer buf : started) {
            if (localBitfield.has(buf.pieceIndex) || !remoteBitfield.has(buf.pieceIndex)) {
                continue;
            }
            // In non-endgame mode keep one peer pinned per piece so SHA-256 failure attribution stays exact
            if (!endgame && buf.ownerPeerId != null && !buf.ownerPeerId.equals(peerId)) {
                continue;
            }
            BlockRequest req = pickBlockFromBuffer(buf, peerId, now, false);
            if (req != null) {
                if (buf.ownerPeerId == null) {
                    buf.ownerPeerId = peerId;
                }
                return req;
            }
        }

        // Second: open a new piece using Random-First (0 verified) or Rarest-First
        int nextPiece = selectNextPieceIndex(remoteBitfield);
        if (nextPiece >= 0) {
            PieceBuffer buf = activePieces.computeIfAbsent(
                    nextPiece,
                    idx -> new PieceBuffer(idx, meta.pieceLength(idx), blockSize)
            );
            BlockRequest req = pickBlockFromBuffer(buf, peerId, now, false);
            if (req != null) {
                if (buf.ownerPeerId == null) {
                    buf.ownerPeerId = peerId;
                }
                return req;
            }
        }

        // Third: allow any peer to assist with an existing started piece if no unstarted pieces remain
        for (PieceBuffer buf : started) {
            if (localBitfield.has(buf.pieceIndex) || !remoteBitfield.has(buf.pieceIndex)) {
                continue;
            }
            BlockRequest req = pickBlockFromBuffer(buf, peerId, now, endgame);
            if (req != null) {
                return req;
            }
        }
        return null;
    }

    private BlockRequest pickBlockFromBuffer(PieceBuffer buf, String peerId, long now, boolean allowDuplicate) {
        for (int b = 0; b < buf.blockCount; b++) {
            if (buf.received[b]) {
                continue;
            }
            Set<String> inflight = buf.inflightPeers.get(b);
            if (inflight.contains(peerId)) {
                continue;
            }
            boolean timedOut = (buf.requestedAtNanos[b] > 0) && (now - buf.requestedAtNanos[b] > REQUEST_TIMEOUT_NANOS);
            if (inflight.isEmpty() || timedOut || allowDuplicate) {
                boolean isDup = !inflight.isEmpty() && !timedOut;
                if (timedOut) {
                    inflight.clear();
                }
                inflight.add(peerId);
                buf.requestedAtNanos[b] = now;
                return new BlockRequest(buf.pieceIndex, b * buf.blockSize, buf.blockLength(b), isDup);
            }
        }
        return null;
    }

    /**
     * Picks an unstarted missing piece available on remoteBitfield.
     * Public for direct unit testing of rarest-first ordering.
     */
    public synchronized int selectNextPieceIndex(Bitfield remoteBitfield) {
        List<Integer> candidates = new ArrayList<>();
        boolean randomFirst = localBitfield.count() == 0;
        int minAvail = Integer.MAX_VALUE;

        for (int i=0; i < meta.pieceCount(); i++) {
            if (localBitfield.has(i) || activePieces.containsKey(i) || !remoteBitfield.has(i)) {
                continue;
            }
            if (randomFirst) {
                candidates.add(i);
            } else {
                int avail = Math.max(1, availability[i]);
                if (avail < minAvail) {
                    minAvail = avail;
                    candidates.clear();
                    candidates.add(i);
                } else if (avail == minAvail) {
                    candidates.add(i);
                }
            }
        }
        if (candidates.isEmpty()) {
            return -1;
        }
        return candidates.get(ThreadLocalRandom.current().nextInt(candidates.size()));
    }

    /**
     * Records an arriving block, returns peers that should receive CANCEL frames
     * if this block was also requested in endgame, and returns the assembled piece
     * bytes once all blocks of the piece arrive.
     */
    public synchronized BlockArrivalResult onBlockReceived(String peerId, int pieceIndex, int begin, byte[] block) {
        if (localBitfield.has(pieceIndex)) {
            return new BlockArrivalResult(false, false, null, Collections.emptySet(), Collections.emptySet());
        }
        PieceBuffer buf = activePieces.get(pieceIndex);
        if (buf == null) {
            return new BlockArrivalResult(false, false, null, Collections.emptySet(), Collections.emptySet());
        }
        if (begin < 0 || begin % buf.blockSize != 0) {
            return new BlockArrivalResult(false, false, null, Collections.emptySet(), Collections.emptySet());
        }
        int blockIdx = begin / buf.blockSize;
        if (blockIdx < 0 || blockIdx >= buf.blockCount || block.length != buf.blockLength(blockIdx)) {
            return new BlockArrivalResult(false, false, null, Collections.emptySet(), Collections.emptySet());
        }
        if (buf.received[blockIdx]) {
            return new BlockArrivalResult(false, false, null, Collections.emptySet(), Collections.emptySet());
        }

        System.arraycopy(block, 0, buf.data, begin, block.length);
        buf.received[blockIdx] = true;
        buf.receivedCount++;
        buf.contributors.add(peerId);

        //any other peer with this exact block in flight should receive CANCEL
        Set<String> toCancel = new HashSet<>(buf.inflightPeers.get(blockIdx));
        toCancel.remove(peerId);
        buf.inflightPeers.get(blockIdx).clear();

        if (buf.receivedCount == buf.blockCount) {
            activePieces.remove(pieceIndex);
            return new BlockArrivalResult(
                    true,
                    true,
                    buf.data,
                    Set.copyOf(buf.contributors),
                    Set.copyOf(toCancel)
            );
        }
        return new BlockArrivalResult(true, false, null, Collections.emptySet(), Set.copyOf(toCancel));
    }

    /**
     * Releases a single timed-out block reservation for peerId without disturbing
     * other healthy pipelined requests from the same peer.
     */
    public synchronized void releaseBlock(String peerId, int pieceIndex, int begin) {
        PieceBuffer buf = activePieces.get(pieceIndex);
        if (buf == null || begin < 0 || begin % buf.blockSize != 0) {
            return;
        }
        int blockIdx = begin / buf.blockSize;
        if (blockIdx < 0 || blockIdx >= buf.blockCount) {
            return;
        }
        Set<String> inflight = buf.inflightPeers.get(blockIdx);
        if (inflight.remove(peerId) && inflight.isEmpty()) {
            buf.requestedAtNanos[blockIdx] = 0L;
        }
        if (peerId.equals(buf.ownerPeerId)) {
            buf.ownerPeerId = null;
        }
    }

    /**
     * Clears all in-flight block reservations owned by a disconnected or choked peer
     * so other peers can immediately re-request them without waiting for timeout.
     */
    public synchronized void releasePeerInflight(String peerId) {
        for (PieceBuffer buf : activePieces.values()) {
            if (peerId.equals(buf.ownerPeerId)) {
                buf.ownerPeerId = null;
            }
            for (int b = 0; b < buf.blockCount; b++) {
                Set<String> inflight = buf.inflightPeers.get(b);
                if (inflight.remove(peerId) && inflight.isEmpty()) {
                    buf.requestedAtNanos[b] = 0L;
                }
            }
        }
    }

    /**
     * Discards a failed piece buffer after SHA-256 mismatch so honest peers can
     * re-fetch it cleanly.
     */
    public synchronized void resetPiece(int pieceIndex) {
        activePieces.remove(pieceIndex);
    }

    public synchronized BitSet inFlightPieceIndices() {
        BitSet bs = new BitSet(meta.pieceCount());
        for (Integer idx : activePieces.keySet()) {
            bs.set(idx);
        }
        return bs;
    }

    public synchronized int[] availabilitySnapshot() {
        return Arrays.copyOf(availability, availability.length);
    }
}
