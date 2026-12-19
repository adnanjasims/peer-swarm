package dev.peerswarm.core;

import dev.peerswarm.net.PeerAddress;
import dev.peerswarm.net.TokenBucket;
import dev.peerswarm.protocol.PeerMessage;
import dev.peerswarm.storage.PieceStore;
import dev.peerswarm.torrent.TorrentMeta;
import dev.peerswarm.tracker.UdpTrackerClient;
import dev.peerswarm.tracker.UdpTrackerServer;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Autonomous BitTorrent-compatible P2P node.
 *
 * Coordinates raw TCP peer sessions on Java 21 virtual threads, BEP 15 UDP
 * tracker announces, rarest-first + endgame piece scheduling, Tit-for-Tat
 * choking cycles, SHA-256 verification, and Byzantine peer banning.
 */
public final class PeerNode implements Closeable {

    private final TorrentMeta meta;
    private final PeerConfig config;
    private final byte[] peerIdBytes;
    private final String peerIdAscii;
    private final PieceStore store;
    private final PieceSelector selector;
    private final ChokingManager chokingManager;
    private final TokenBucket uploadBucket;
    private final TokenBucket downloadBucket;

    private final Map<String, PeerConnection> connections = new ConcurrentHashMap<>();
    private final Set<String> dialingAddresses = ConcurrentHashMap.newKeySet();
    private final Map<String, AtomicInteger> peerStrikes = new ConcurrentHashMap<>();
    private final Set<String> bannedPeerIds = ConcurrentHashMap.newKeySet();
    private final Set<String> bannedAddresses = ConcurrentHashMap.newKeySet();

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong totalBytesDownloaded = new AtomicLong(0);
    private final AtomicLong totalBytesUploaded = new AtomicLong(0);
    private final AtomicLong rateSampleDownloaded = new AtomicLong(0);
    private final AtomicLong rateSampleUploaded = new AtomicLong(0);
    private final AtomicLong lastRateSampleNanos = new AtomicLong(System.nanoTime());
    private final AtomicInteger corruptPiecesRejected = new AtomicInteger(0);
    private final AtomicLong firstCorruptTimestampNanos = new AtomicLong(0);
    private final AtomicLong firstBanDetectionMs = new AtomicLong(-1);
    private final CountDownLatch completedLatch = new CountDownLatch(1);

    private ServerSocket serverSocket;
    private ExecutorService virtualPool;
    private ScheduledExecutorService scheduler;
    private volatile long startTimeNanos;
    private volatile long completedTimeNanos;
    private volatile double lastDownloadMbps;
    private volatile double lastUploadMbps;

    public PeerNode(TorrentMeta meta, PeerConfig config) throws IOException {
        this.meta = meta;
        this.config = config;
        this.peerIdBytes = PeerMessage.formatPeerId(config.peerLabel());
        this.peerIdAscii = new String(peerIdBytes, StandardCharsets.US_ASCII).trim();
        this.store = config.isSeeder()
                ? PieceStore.openForSeeding(meta, config.seedFile())
                : PieceStore.openOrResume(meta, config.workDir(), config.verifyOnResume());
        this.selector = new PieceSelector(meta, store.bitfield());
        this.chokingManager = new ChokingManager(config.maxUnchokedPeers());
        this.uploadBucket = new TokenBucket(config.uploadLimitBytesPerSec());
        this.downloadBucket = new TokenBucket(config.downloadLimitBytesPerSec());
        if (store.bitfield().isComplete()) {
            completedLatch.countDown();
        }
    }

    public void start() throws IOException {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        startTimeNanos = System.nanoTime();
        serverSocket = new ServerSocket(config.listenPort(), 128, InetAddress.getLoopbackAddress());
        virtualPool = Executors.newVirtualThreadPerTaskExecutor();
        scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "peer-sched-" + config.peerLabel());
            t.setDaemon(true);
            return t;
        });

        virtualPool.submit(this::acceptLoop);

        // Periodic Tit-for-Tat rechoke cycle
        scheduler.scheduleAtFixedRate(
                this::runRechokeCycle,
                config.rechokeIntervalMs(),
                config.rechokeIntervalMs(),
                TimeUnit.MILLISECONDS
        );

        // Periodic pipeline nudge handles recovery after timeouts or choking transitions
        scheduler.scheduleAtFixedRate(this::nudgePipelines, 350, 350, TimeUnit.MILLISECONDS);

        if (config.trackerPort() > 0) {
            announceToTracker(UdpTrackerServer.EVENT_STARTED);
            scheduler.scheduleAtFixedRate(
                    () -> announceToTracker(UdpTrackerServer.EVENT_NONE),
                    2500,
                    2500,
                    TimeUnit.MILLISECONDS
            );
        }
    }

    public int listenPort() {
        return serverSocket == null ? config.listenPort() : serverSocket.getLocalPort();
    }

    public PeerAddress localAddress() {
        return new PeerAddress("127.0.0.1", listenPort());
    }

    public void connectToPeer(PeerAddress address) {
        if (!running.get() || address.port() == listenPort()) {
            return;
        }
        String addrKey = address.key();
        if (bannedAddresses.contains(addrKey) || !dialingAddresses.add(addrKey)) {
            return;
        }
        //skip if we already hold an active connection to this host:port
        for (PeerConnection existing : connections.values()) {
            if (addrKey.equals(existing.remoteAddressKey())) {
                dialingAddresses.remove(addrKey);
                return;
            }
        }
        virtualPool.submit(() -> {
            try {
                Socket sock = new Socket();
                sock.connect(new InetSocketAddress(address.host(), address.port()), 3000);
                PeerConnection conn = new PeerConnection(this, sock, addrKey, true);
                conn.runSession();
            } catch (IOException ignored) {
                // Peer unavailable or refused connection
            } finally {
                dialingAddresses.remove(addrKey);
            }
        });
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                Socket client = serverSocket.accept();
                String addrKey = client.getInetAddress().getHostAddress() + ":" + client.getPort();
                virtualPool.submit(() -> {
                    try {
                        PeerConnection conn = new PeerConnection(this, client, addrKey, false);
                        conn.runSession();
                    } catch (IOException ignored) {
                    }
                });
            } catch (IOException e) {
                if (running.get()) {
                    // Server socket still open; ignore transient accept error
                }
            }
        }
    }

    /**
     * Registers a post-handshake peer connection using deterministic peerId
     * tie-breaking so simultaneous outbound+inbound connects never mutually
     * close each other's surviving socket.
     */
    synchronized boolean registerConnection(PeerConnection conn) {
        if (!running.get() || isPeerBanned(conn.remotePeerId())) {
            return false;
        }
        String rId = conn.remotePeerId();
        PeerConnection existing = connections.get(rId);
        if (existing == null || existing.isClosed()) {
            connections.put(rId, conn);
            return true;
        }
        // Keep the connection initiated by whichever peer has the smaller peerId
        boolean localShouldInitiate = peerIdAscii.compareTo(rId) < 0;
        boolean incomingWins = (conn.isInitiator() == localShouldInitiate)
                && (existing.isInitiator() != localShouldInitiate);
        if (incomingWins) {
            connections.put(rId, conn);
            existing.close();
            return true;
        }
        return false;
    }

    void onConnectionClosed(PeerConnection conn) {
        if (conn.remotePeerId() != null) {
            // Only release selector state if this connection was the active session for remotePeerId
            boolean wasActive = connections.remove(conn.remotePeerId(), conn);
            if (wasActive) {
                selector.releasePeerInflight(conn.remotePeerId());
            }
            if (conn.hasRegisteredBitfield() && conn.remoteBitfield() != null) {
                selector.removePeerBitfield(conn.remoteBitfield());
            }
            if (wasActive) {
                nudgePipelines();
            }
        }
    }

    /**
     * Immediately unchokes a newly interested peer when free upload slots exist
     * so small swarms do not wait an entire rechoke cycle to start transferring.
     */
    void triggerQuickUnchokeCheck(PeerConnection conn) {
        long unchokedCount = connections.values().stream().filter(c -> !c.isAmChoking()).count();
        if (unchokedCount < config.maxUnchokedPeers()) {
            conn.setAmChoking(false);
        }
    }

    private void runRechokeCycle() {
        if (!running.get() || connections.isEmpty()) {
            return;
        }
        List<ChokingManager.PeerMetrics> metrics = new ArrayList<>();
        for (PeerConnection conn : connections.values()) {
            if (!conn.isClosed() && conn.remotePeerId() != null) {
                metrics.add(conn.sampleAndDecayRates());
            }
        }
        Set<String> winners = chokingManager.selectUnchoked(metrics, store.bitfield().isComplete());
        for (PeerConnection conn : connections.values()) {
            if (conn.remotePeerId() != null) {
                conn.setAmChoking(!winners.contains(conn.remotePeerId()));
            }
        }
    }

    private void nudgePipelines() {
        if (!running.get() || store.bitfield().isComplete()) {
            return;
        }
        for (PeerConnection conn : connections.values()) {
            conn.evictTimedOutRequests();
            conn.refreshInterest();
            conn.fillPipeline();
        }
    }

    void onBlockArrived(PeerConnection source, int pieceIndex, int begin, byte[] block) throws IOException {
        PieceSelector.BlockArrivalResult res = selector.onBlockReceived(source.remotePeerId(), pieceIndex, begin, block);
        if (!res.accepted()) {
            return;
        }

        // Send endgame CANCEL frames immediately to any slower peer still fetching the same block
        for (String cancelTargetId : res.peersToCancel()) {
            PeerConnection other = connections.get(cancelTargetId);
            if (other != null) {
                other.sendCancel(pieceIndex, begin, block.length);
            }
        }

        if (!res.pieceCompleted()) {
            return;
        }

        long verifyStartNanos = System.nanoTime();
        boolean valid = store.verifyAndCommitPiece(pieceIndex, res.completedPieceBytes());
        if (valid) {
            //clear suspect strikes for peers that just helped verify a valid piece
            for (String honestId : res.contributingPeerIds()) {
                peerStrikes.remove(honestId);
            }
            broadcastHave(pieceIndex);
            if (store.bitfield().isComplete() && completedLatch.getCount() > 0) {
                completedTimeNanos = System.nanoTime();
                completedLatch.countDown();
                // Immediately send NOT_INTERESTED to seeders so they free upload slots for remaining leechers
                for (PeerConnection c : connections.values()) {
                    c.refreshInterest();
                }
                if (config.trackerPort() > 0) {
                    virtualPool.submit(() -> announceToTracker(UdpTrackerServer.EVENT_COMPLETED));
                }
            }
        } else {
            // Piece failed SHA-256 verification: discard buffer, penalize contributors, ban rogue peer
            corruptPiecesRejected.incrementAndGet();
            firstCorruptTimestampNanos.compareAndSet(0, verifyStartNanos);
            selector.resetPiece(pieceIndex);
            penalizeCorruptContributors(res.contributingPeerIds(), verifyStartNanos);
            nudgePipelines();
        }
    }

    private void penalizeCorruptContributors(Set<String> contributors, long detectedAtNanos) {
        for (String culpritId : contributors) {
            int strikes = peerStrikes.computeIfAbsent(culpritId, k -> new AtomicInteger(0)).incrementAndGet();
            // Sole-source corruption is 100% deterministic; shared pieces require repeated strikes to avoid banning honest peers
            boolean deterministicCulprit = contributors.size() == 1;
            int threshold = Math.max(2, config.strikeBanThreshold());
            if (deterministicCulprit || strikes >= threshold) {
                banPeer(culpritId, detectedAtNanos);
            }
        }
    }

    private void banPeer(String peerId, long detectedAtNanos) {
        if (bannedPeerIds.add(peerId)) {
            PeerConnection conn = connections.remove(peerId);
            if (conn != null) {
                bannedAddresses.add(conn.remoteAddressKey());
                conn.close();
            }
            selector.releasePeerInflight(peerId);
            long latencyMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - detectedAtNanos));
            firstBanDetectionMs.compareAndSet(-1, latencyMs);
        }
    }

    private void broadcastHave(int pieceIndex) {
        for (PeerConnection conn : connections.values()) {
            conn.sendHave(pieceIndex);
        }
    }

    private void announceToTracker(int event) {
        if (config.trackerPort() <= 0) {
            return;
        }
        try {
            // Use a short single-shot timeout on STOPPED so teardown never blocks on a dead tracker
            int timeoutMs = (event == UdpTrackerServer.EVENT_STOPPED) ? 100 : 500;
            int attempts = (event == UdpTrackerServer.EVENT_STOPPED) ? 1 : 3;
            UdpTrackerClient client = new UdpTrackerClient(config.trackerHost(), config.trackerPort(), timeoutMs, attempts);
            long left = Math.max(0L, meta.fileLength() - (long) store.bitfield().count() * meta.nominalPieceLength());
            if (store.bitfield().isComplete()) {
                left = 0L;
            }
            UdpTrackerClient.AnnounceResponse resp = client.announce(
                    meta.infoHash(),
                    peerIdBytes,
                    listenPort(),
                    totalBytesDownloaded.get(),
                    left,
                    totalBytesUploaded.get(),
                    event
            );
            for (PeerAddress addr : resp.peers()) {
                connectToPeer(addr);
            }
        } catch (IOException ignored) {
            // Tracker temporarily unreachable; will retry on next announce tick
        }
    }

    public boolean awaitCompletion(long timeout, TimeUnit unit) throws InterruptedException {
        return completedLatch.await(timeout, unit);
    }

    public long elapsedDownloadMillis() {
        long end = completedTimeNanos > 0 ? completedTimeNanos : System.nanoTime();
        return Math.max(1L, TimeUnit.NANOSECONDS.toMillis(end - startTimeNanos));
    }

    public PeerSnapshot snapshot() {
        long now = System.nanoTime();
        long prev = lastRateSampleNanos.getAndSet(now);
        double dt = Math.max(0.05, (now - prev) / 1_000_000_000.0);
        long dlDelta = rateSampleDownloaded.getAndSet(0);
        long ulDelta = rateSampleUploaded.getAndSet(0);
        lastDownloadMbps = (dlDelta / dt) / (1024.0 * 1024.0);
        lastUploadMbps = (ulDelta / dt) / (1024.0 * 1024.0);

        String role;
        if (config.isRogue()) {
            role = "ROGUE";
        } else if (config.isSeeder()) {
            role = "SEED";
        } else if (store.bitfield().isComplete()) {
            role = "DONE";
        } else {
            role = "LEECH";
        }

        return new PeerSnapshot(
                config.peerLabel(),
                peerIdAscii,
                listenPort(),
                role,
                store.bitfield().count(),
                meta.pieceCount(),
                store.resumedPieceCount(),
                totalBytesDownloaded.get(),
                totalBytesUploaded.get(),
                lastDownloadMbps,
                lastUploadMbps,
                connections.size(),
                bannedPeerIds.size(),
                corruptPiecesRejected.get(),
                firstBanDetectionMs.get(),
                store.bitfield().snapshot(),
                selector.inFlightPieceIndices(),
                store.bitfield().isComplete()
        );
    }

    void recordBytesDownloaded(int n) {
        totalBytesDownloaded.addAndGet(n);
        rateSampleDownloaded.addAndGet(n);
    }

    void recordBytesUploaded(int n) {
        totalBytesUploaded.addAndGet(n);
        rateSampleUploaded.addAndGet(n);
    }

    public boolean isPeerBanned(String idOrAddr) {
        return idOrAddr != null && (bannedPeerIds.contains(idOrAddr) || bannedAddresses.contains(idOrAddr));
    }
    public boolean isRunning() { return running.get(); }
    public TorrentMeta meta() { return meta; }
    public PeerConfig config() { return config; }
    public PieceStore store() { return store; }
    public PieceSelector selector() { return selector; }
    public TokenBucket uploadBucket() { return uploadBucket; }
    public TokenBucket downloadBucket() { return downloadBucket; }
    public byte[] peerIdBytes() { return peerIdBytes; }
    public String peerIdAscii() { return peerIdAscii; }
    public long totalBytesDownloaded() { return totalBytesDownloaded.get(); }
    public long totalBytesUploaded() { return totalBytesUploaded.get(); }
    public int corruptPiecesRejected() { return corruptPiecesRejected.get(); }
    public int bannedPeerCount() { return bannedPeerIds.size(); }

    /**
     * Simulates an abrupt process crash (similar to kill -9) by closing sockets
     * immediately without sending a tracker STOPPED event or flushing extra state.
     */
    public void simulateAbruptCrash() {
        running.set(false);
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        for (PeerConnection conn : connections.values()) {
            conn.close();
        }
        connections.clear();
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException ignored) {
        }
        if (virtualPool != null) {
            virtualPool.shutdownNow();
        }
        try {
            store.close();
        } catch (IOException ignored) {
        }
    }

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            try {
                store.close();
            } catch (IOException ignored) {
            }
            return;
        }
        if (config.trackerPort() > 0) {
            announceToTracker(UdpTrackerServer.EVENT_STOPPED);
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        for (PeerConnection conn : connections.values()) {
            conn.close();
        }
        connections.clear();
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException ignored) {
        }
        if (virtualPool != null) {
            virtualPool.shutdownNow();
        }
        try {
            store.close();
        } catch (IOException ignored) {
        }
    }
}
