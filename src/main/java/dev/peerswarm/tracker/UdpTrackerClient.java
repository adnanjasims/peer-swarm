package dev.peerswarm.tracker;

import dev.peerswarm.net.PeerAddress;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * BEP 0015 UDP Tracker Client with exponential retransmission backoff.
 */
public final class UdpTrackerClient {

    private final String trackerHost;
    private final int trackerPort;
    private final int baseTimeoutMs;
    private final int maxAttempts;

    public record AnnounceResponse(int intervalSec, int leechers, int seeders, List<PeerAddress> peers) {}

    public UdpTrackerClient(String trackerHost, int trackerPort) {
        this(trackerHost, trackerPort, 500, 3);
    }

    public UdpTrackerClient(String trackerHost, int trackerPort, int baseTimeoutMs) {
        this(trackerHost, trackerPort, baseTimeoutMs, 3);
    }

    public UdpTrackerClient(String trackerHost, int trackerPort, int baseTimeoutMs, int maxAttempts) {
        this.trackerHost = trackerHost;
        this.trackerPort = trackerPort;
        this.baseTimeoutMs = baseTimeoutMs;
        this.maxAttempts = Math.max(1, maxAttempts);
    }

    public AnnounceResponse announce(
            byte[] infoHash,
            byte[] peerId,
            int listenPort,
            long downloaded,
            long left,
            long uploaded,
            int event
    ) throws IOException {
        InetAddress addr = InetAddress.getByName(trackerHost);
        try (DatagramSocket sock = new DatagramSocket()) {
            long connId = connect(sock, addr);
            return sendAnnounce(sock, addr, connId, infoHash, peerId, listenPort, downloaded, left, uploaded, event);
        }
    }

    private long connect(DatagramSocket sock, InetAddress addr) throws IOException {
        int txId = ThreadLocalRandom.current().nextInt();
        ByteBuffer req = ByteBuffer.allocate(16);
        req.putLong(UdpTrackerServer.PROTOCOL_ID);
        req.putInt(UdpTrackerServer.ACTION_CONNECT);
        req.putInt(txId);

        byte[] resp = sendWithRetry(sock, addr, req.array(), maxAttempts);
        if (resp.length < 16) {
            throw new IOException("Truncated UDP tracker connect response");
        }
        ByteBuffer in = ByteBuffer.wrap(resp);
        int action = in.getInt();
        int respTxId = in.getInt();
        if (action == UdpTrackerServer.ACTION_ERROR) {
            throw new IOException("Tracker connect error: " + new String(resp, 8, resp.length - 8, StandardCharsets.UTF_8));
        }
        if (action != UdpTrackerServer.ACTION_CONNECT || respTxId != txId) {
            throw new IOException("Mismatched UDP tracker connect response");
        }
        return in.getLong();
    }

    private AnnounceResponse sendAnnounce(
            DatagramSocket sock,
            InetAddress addr,
            long connId,
            byte[] infoHash,
            byte[] peerId,
            int listenPort,
            long downloaded,
            long left,
            long uploaded,
            int event
    ) throws IOException {
        int txId = ThreadLocalRandom.current().nextInt();
        ByteBuffer req = ByteBuffer.allocate(98);
        req.putLong(connId);
        req.putInt(UdpTrackerServer.ACTION_ANNOUNCE);
        req.putInt(txId);
        req.put(infoHash);
        req.put(peerId);
        req.putLong(downloaded);
        req.putLong(left);
        req.putLong(uploaded);
        req.putInt(event);
        req.putInt(0); // default IP = sender address
        req.putInt(ThreadLocalRandom.current().nextInt());
        req.putInt(50); // num_want
        req.putShort((short) listenPort);

        byte[] resp = sendWithRetry(sock, addr, req.array(), maxAttempts);
        if (resp.length < 20) {
            throw new IOException("Truncated UDP tracker announce response");
        }
        ByteBuffer in = ByteBuffer.wrap(resp);
        int action = in.getInt();
        int respTxId = in.getInt();
        if (action == UdpTrackerServer.ACTION_ERROR) {
            throw new IOException("Tracker announce error: " + new String(resp, 8, resp.length - 8, StandardCharsets.UTF_8));
        }
        if (action != UdpTrackerServer.ACTION_ANNOUNCE || respTxId != txId) {
            throw new IOException("Mismatched UDP tracker announce response");
        }

        int interval = in.getInt();
        int leechers = in.getInt();
        int seeders = in.getInt();
        int peerBytes = resp.length - 20;
        List<PeerAddress> peers = new ArrayList<>(peerBytes / 6);
        for (int off = 20; off + 6 <= resp.length; off += 6) {
            peers.add(PeerAddress.fromCompactIpv4Bytes(resp, off));
        }
        return new AnnounceResponse(interval, leechers, seeders, peers);
    }

    private byte[] sendWithRetry(DatagramSocket sock, InetAddress addr, byte[] payload, int maxAttempts) throws IOException {
        IOException lastError = null;
        byte[] recvBuf = new byte[4096];
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            //exponential timeout per BEP 15 retry guidance
            sock.setSoTimeout(baseTimeoutMs << attempt);
            DatagramPacket out = new DatagramPacket(payload, payload.length, addr, trackerPort);
            sock.send(out);
            DatagramPacket in = new DatagramPacket(recvBuf, recvBuf.length);
            try {
                sock.receive(in);
                byte[] copy = new byte[in.getLength()];
                System.arraycopy(in.getData(), in.getOffset(), copy, 0, copy.length);
                return copy;
            } catch (SocketTimeoutException timeout) {
                lastError = timeout;
            }
        }
        throw new IOException("UDP tracker request timed out after " + maxAttempts + " attempts", lastError);
    }
}
