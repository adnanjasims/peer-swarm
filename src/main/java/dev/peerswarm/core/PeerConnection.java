package dev.peerswarm.core;

import dev.peerswarm.net.TokenBucket;
import dev.peerswarm.protocol.PeerMessage;
import dev.peerswarm.protocol.WireCodec;
import dev.peerswarm.storage.Bitfield;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Full-duplex TCP session with a single remote peer.
 *
 * Separates control frames (CHOKE, UNCHOKE, INTERESTED, HAVE, BITFIELD, REQUEST,
 * CANCEL) from bulk PIECE data frames so throttled uploads can never drop or
 * head-of-line-block protocol state transitions. Tracks exact in-flight block
 * requests with timestamps to prevent pipeline deadlocks on choke/timeout races.
 */
public final class PeerConnection implements Closeable {

    private record BlockKey(int pieceIndex, int begin, int length) {}

    private static final long INFLIGHT_TIMEOUT_NANOS = 2_500_000_000L;

    private final PeerNode owner;
    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private final String remoteAddressKey;
    private final boolean initiator;

    // Priority separation: control frames are never dropped and always drain before bulk PIECE frames
    private final BlockingQueue<PeerMessage> controlQueue = new LinkedBlockingQueue<>();
    private final BlockingQueue<PeerMessage> dataQueue = new LinkedBlockingQueue<>(256);
    private final BlockingQueue<Boolean> wakeupSignal = new LinkedBlockingQueue<>(1);

    private final Map<BlockKey, Long> inflightRequests = new ConcurrentHashMap<>();
    private final Set<BlockKey> cancelledRemoteRequests = ConcurrentHashMap.newKeySet();

    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicLong downloadedWindowBytes = new AtomicLong(0);
    private final AtomicLong uploadedWindowBytes = new AtomicLong(0);
    private final AtomicLong lastWindowResetNanos = new AtomicLong(System.nanoTime());

    private volatile String remotePeerId;
    private volatile Bitfield remoteBitfield;
    private volatile boolean registeredBitfield = false;
    private volatile boolean amChoking = true;
    private volatile boolean amInterested = false;
    private volatile boolean peerChoking = true;
    private volatile boolean peerInterested = false;
    private volatile double ewmaDownloadBps = 0.0;
    private volatile double ewmaUploadBps = 0.0;
    private volatile long lastInboundActivityNanos = System.nanoTime();

    private Thread writerThread;

    public PeerConnection(PeerNode owner, Socket socket, String remoteAddressKey, boolean initiator) throws IOException {
        this.owner = owner;
        this.socket = socket;
        this.remoteAddressKey = remoteAddressKey;
        this.initiator = initiator;
        this.socket.setTcpNoDelay(true);
        this.socket.setSoTimeout(10_000);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 64 * 1024));
    }

    public void runSession() {
        try {
            if (!performHandshake()) {
                return;
            }
            if (owner.isPeerBanned(remotePeerId) || owner.isPeerBanned(remoteAddressKey)) {
                return;
            }
            if (!owner.registerConnection(this)) {
                return;
            }

            writerThread = Thread.ofVirtual()
                    .name("peer-writer-" + owner.config().peerLabel() + "-" + remotePeerId)
                    .start(this::writerLoop);

            //send initial BITFIELD immediately if we have any verified pieces
            Bitfield local = owner.store().bitfield();
            if (local.count() > 0) {
                enqueueControl(PeerMessage.bitfield(local.toBytes()));
            }

            readerLoop();
        } catch (IOException | InterruptedException ignored) {
            // Normal disconnect or shutdown interruption
        } finally {
            close();
            owner.onConnectionClosed(this);
        }
    }

    private boolean performHandshake() throws IOException {
        PeerMessage.Handshake localHs = new PeerMessage.Handshake(owner.meta().infoHash(), owner.peerIdBytes());
        PeerMessage.Handshake remoteHs;
        if (initiator) {
            WireCodec.writeHandshake(out, localHs);
            remoteHs = WireCodec.readHandshake(in);
        } else {
            remoteHs = WireCodec.readHandshake(in);
            WireCodec.writeHandshake(out, localHs);
        }

        if (!Arrays.equals(remoteHs.infoHash(), owner.meta().infoHash())) {
            return false;
        }
        String rId = remoteHs.peerIdAscii();
        if (rId.equals(owner.peerIdAscii())) {
            return false; //reject accidental self-connection
        }
        this.remotePeerId = rId;
        this.remoteBitfield = new Bitfield(owner.meta().pieceCount());
        return true;
    }

    private void readerLoop() throws IOException, InterruptedException {
        while (!closed.get() && owner.isRunning()) {
            PeerMessage msg;
            try {
                msg = WireCodec.readMessage(in);
            } catch (java.net.SocketTimeoutException timeout) {
                if (System.nanoTime() - lastInboundActivityNanos > 30_000_000_000L) {
                    break;
                }
                enqueueControl(PeerMessage.keepAlive());
                evictTimedOutRequests();
                fillPipeline();
                continue;
            }
            if (msg == null) {
                break;
            }
            lastInboundActivityNanos = System.nanoTime();
            handleMessage(msg);
        }
    }

    private void handleMessage(PeerMessage msg) throws IOException, InterruptedException {
        switch (msg.type()) {
            case KEEP_ALIVE -> {
                // keep-alive refreshed lastInboundActivityNanos
            }
            case CHOKE -> {
                peerChoking = true;
                inflightRequests.clear();
                owner.selector().releasePeerInflight(remotePeerId);
            }
            case UNCHOKE -> {
                peerChoking = false;
                fillPipeline();
            }
            case INTERESTED -> {
                peerInterested = true;
                owner.triggerQuickUnchokeCheck(this);
            }
            case NOT_INTERESTED -> peerInterested = false;
            case HAVE -> {
                int idx = msg.pieceIndex();
                if (idx >= 0 && idx < owner.meta().pieceCount()) {
                    if (remoteBitfield.set(idx)) {
                        owner.selector().recordPeerHave(idx);
                    }
                    refreshInterest();
                    fillPipeline();
                }
            }
            case BITFIELD -> {
                Bitfield parsed = Bitfield.fromBytes(msg.payload(), owner.meta().pieceCount());
                Bitfield previous = this.remoteBitfield;
                this.remoteBitfield = parsed;
                if (registeredBitfield) {
                    owner.selector().removePeerBitfield(previous);
                }
                owner.selector().addPeerBitfield(parsed);
                registeredBitfield = true;
                refreshInterest();
                fillPipeline();
            }
            case REQUEST -> handleRemoteRequest(msg.pieceIndex(), msg.begin(), msg.length());
            case PIECE -> handleIncomingPiece(msg.pieceIndex(), msg.begin(), msg.payload());
            case CANCEL -> cancelledRemoteRequests.add(new BlockKey(msg.pieceIndex(), msg.begin(), msg.length()));
        }
    }

    private void handleRemoteRequest(int pieceIndex, int begin, int length) throws IOException {
        if (amChoking) {
            return;
        }
        if (length <= 0 || length > 64 * 1024) {
            return; //guard against oversized block requests
        }
        BlockKey key = new BlockKey(pieceIndex, begin, length);
        if (cancelledRemoteRequests.remove(key)) {
            return;
        }
        if (!owner.store().bitfield().has(pieceIndex)) {
            return;
        }

        byte[] block = owner.store().readBlock(pieceIndex, begin, length);

        // If configured as a simulated Byzantine peer, flip a byte in the served block
        double corruptProb = owner.config().corruptBlockProbability();
        if (corruptProb > 0.0 && ThreadLocalRandom.current().nextDouble() < corruptProb) {
            block = block.clone();
            block[block.length / 2] ^= (byte) 0xFF;
        }

        enqueueData(PeerMessage.piece(pieceIndex, begin, block));
    }

    private void handleIncomingPiece(int pieceIndex, int begin, byte[] block) throws IOException, InterruptedException {
        TokenBucket dlBucket = owner.downloadBucket();
        if (!dlBucket.isUnlimited()) {
            dlBucket.acquire(block.length);
        }
        inflightRequests.remove(new BlockKey(pieceIndex, begin, block.length));
        downloadedWindowBytes.addAndGet(block.length);
        owner.recordBytesDownloaded(block.length);

        owner.onBlockArrived(this, pieceIndex, begin, block);
        refreshInterest();
        fillPipeline();
    }

    private void writerLoop() {
        try {
            TokenBucket ulBucket = owner.uploadBucket();
            while (!closed.get() && owner.isRunning()) {
                PeerMessage msg = controlQueue.poll();
                if (msg == null) {
                    msg = dataQueue.poll();
                }
                if (msg == null) {
                    wakeupSignal.poll(200, TimeUnit.MILLISECONDS);
                    continue;
                }
                if (msg.type() == PeerMessage.Type.PIECE) {
                    BlockKey key = new BlockKey(msg.pieceIndex(), msg.begin(), msg.length());
                    if (cancelledRemoteRequests.remove(key)) {
                        continue;
                    }
                    if (!ulBucket.isUnlimited()) {
                        ulBucket.acquire(msg.length());
                    }
                    uploadedWindowBytes.addAndGet(msg.length());
                    owner.recordBytesUploaded(msg.length());
                }
                WireCodec.writeMessage(out, msg);
            }
        } catch (IOException | InterruptedException ignored) {
            // Peer closed or interrupted during write
        } finally {
            close();
        }
    }

    public void evictTimedOutRequests() {
        if (inflightRequests.isEmpty()) {
            return;
        }
        long now = System.nanoTime();
        Iterator<Map.Entry<BlockKey, Long>> it = inflightRequests.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<BlockKey, Long> e = it.next();
            if (now - e.getValue() > INFLIGHT_TIMEOUT_NANOS) {
                BlockKey key = e.getKey();
                it.remove();
                if (remotePeerId != null) {
                    owner.selector().releaseBlock(remotePeerId, key.pieceIndex(), key.begin());
                }
            }
        }
    }

    public void fillPipeline() {
        if (closed.get() || peerChoking || !amInterested || owner.store().bitfield().isComplete()) {
            return;
        }
        evictTimedOutRequests();
        int depth=owner.config().pipelineDepth();
        while (inflightRequests.size() < depth) {
            PieceSelector.BlockRequest next = owner.selector().nextBlockForPeer(remotePeerId, remoteBitfield);
            if (next == null) {
                break;
            }
            BlockKey key = new BlockKey(next.pieceIndex(), next.begin(), next.length());
            inflightRequests.put(key, System.nanoTime());
            enqueueControl(PeerMessage.request(next.pieceIndex(), next.begin(), next.length()));
        }
    }

    public void refreshInterest() {
        if (closed.get()) {
            return;
        }
        boolean shouldBeInterested = owner.selector().isInterestedIn(remoteBitfield);
        if (shouldBeInterested != amInterested) {
            amInterested = shouldBeInterested;
            enqueueControl(shouldBeInterested ? PeerMessage.interested() : PeerMessage.notInterested());
        }
    }

    public void setAmChoking(boolean choke) {
        if (closed.get() || this.amChoking == choke) {
            return;
        }
        this.amChoking = choke;
        if (choke) {
            dataQueue.clear(); //drop queued outbound blocks immediately on choke
        }
        enqueueControl(choke ? PeerMessage.choke() : PeerMessage.unchoke());
    }

    public void sendHave(int pieceIndex) {
        if (!closed.get()) {
            enqueueControl(PeerMessage.have(pieceIndex));
        }
    }

    public void sendCancel(int pieceIndex, int begin, int length) {
        if (!closed.get()) {
            inflightRequests.remove(new BlockKey(pieceIndex, begin, length));
            enqueueControl(PeerMessage.cancel(pieceIndex, begin, length));
        }
    }

    public ChokingManager.PeerMetrics sampleAndDecayRates() {
        long now = System.nanoTime();
        long prev = lastWindowResetNanos.getAndSet(now);
        double elapsedSec = Math.max(0.05, (now - prev) / 1_000_000_000.0);
        double instDl = downloadedWindowBytes.getAndSet(0) / elapsedSec;
        double instUl = uploadedWindowBytes.getAndSet(0) / elapsedSec;
        // Exponentially weighted moving average smooths bursty TCP deliveries
        ewmaDownloadBps = 0.6 * instDl + 0.4 * ewmaDownloadBps;
        ewmaUploadBps = 0.6 * instUl + 0.4 * ewmaUploadBps;
        return new ChokingManager.PeerMetrics(remotePeerId, peerInterested, ewmaDownloadBps, ewmaUploadBps);
    }

    private void enqueueControl(PeerMessage msg) {
        if (!closed.get()) {
            controlQueue.offer(msg);
            wakeupSignal.offer(Boolean.TRUE);
        }
    }

    private void enqueueData(PeerMessage msg) {
        if (!closed.get()) {
            dataQueue.offer(msg);
            wakeupSignal.offer(Boolean.TRUE);
        }
    }

    public boolean isInitiator() { return initiator; }
    public boolean hasRegisteredBitfield() { return registeredBitfield; }
    public String remotePeerId() { return remotePeerId; }
    public String remoteAddressKey() { return remoteAddressKey; }
    public Bitfield remoteBitfield() { return remoteBitfield; }
    public boolean isAmChoking() { return amChoking; }
    public boolean isPeerInterested() { return peerInterested; }
    public boolean isClosed() { return closed.get(); }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            socket.close();
        } catch (IOException ignored) {
        }
        if (writerThread != null) {
            writerThread.interrupt();
        }
    }
}
