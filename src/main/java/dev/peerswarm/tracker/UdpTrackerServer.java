package dev.peerswarm.tracker;

import dev.peerswarm.net.PeerAddress;

import java.io.Closeable;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Zero-dependency BEP 0015 UDP Tracker Server.
 *
 * Implements the two-phase Connect (action=0) + Announce (action=1) handshake
 * over raw UDP datagrams to prevent IP spoofing amplification and return compact
 * 6-byte (IPv4 + port) peer lists for each info_hash swarm.
 */
public final class UdpTrackerServer implements Closeable {

    public static final long PROTOCOL_ID = 0x41727101980L;
    public static final int ACTION_CONNECT = 0;
    public static final int ACTION_ANNOUNCE = 1;
    public static final int ACTION_ERROR = 3;

    public static final int EVENT_NONE = 0;
    public static final int EVENT_COMPLETED = 1;
    public static final int EVENT_STARTED = 2;
    public static final int EVENT_STOPPED = 3;

    private static final long CONNECTION_TTL_NANOS = 120_000_000_000L; // 120s per BEP 15
    private static final long PEER_TTL_NANOS = 300_000_000_000L;

    private final DatagramSocket socket;
    private final SecureRandom rng = new SecureRandom();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Map<Long, ConnectionGrant> grants = new ConcurrentHashMap<>();
    private final Map<String, Map<String, SwarmEntry>> swarms = new ConcurrentHashMap<>();
    private Thread serveThread;

    private record ConnectionGrant(InetAddress address, long expiresAtNanos) {}

    private record SwarmEntry(PeerAddress address, boolean seeder, long lastSeenNanos) {}

    public UdpTrackerServer(int port) throws SocketException {
        this.socket = new DatagramSocket(port, InetAddress.getLoopbackAddress());
    }

    public int port() {
        return socket.getLocalPort();
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        serveThread = Thread.ofVirtual().name("udp-tracker-" + port()).start(this::serveLoop);
    }

    private void serveLoop() {
        byte[] recvBuf = new byte[2048];
        while (running.get()) {
            DatagramPacket packet = new DatagramPacket(recvBuf, recvBuf.length);
            try {
                socket.receive(packet);
                handlePacket(packet);
            } catch (IOException e) {
                if (running.get()) {
                    //ignore transient datagram read glitches while active
                }
            }
        }
    }

    private void handlePacket(DatagramPacket packet) throws IOException {
        int len = packet.getLength();
        if (len < 16) {
            return;
        }
        ByteBuffer in = ByteBuffer.wrap(packet.getData(), packet.getOffset(), len);
        long connectionOrProtoId = in.getLong();
        int action = in.getInt();
        int txId = in.getInt();

        if (action == ACTION_CONNECT) {
            if (connectionOrProtoId != PROTOCOL_ID) {
                sendError(packet, txId, "Invalid BEP 15 protocol magic");
                return;
            }
            long now = System.nanoTime();
            //prune expired connection grants periodically to keep tracker memory bounded
            if (grants.size() > 256) {
                grants.entrySet().removeIf(e -> now > e.getValue().expiresAtNanos());
            }
            long connId = rng.nextLong();
            grants.put(connId, new ConnectionGrant(packet.getAddress(), now + CONNECTION_TTL_NANOS));

            ByteBuffer out = ByteBuffer.allocate(16);
            out.putInt(ACTION_CONNECT);
            out.putInt(txId);
            out.putLong(connId);
            send(packet, out.array());
            return;
        }

        if (action == ACTION_ANNOUNCE) {
            if (len < 98) {
                sendError(packet, txId, "Truncated announce packet");
                return;
            }
            ConnectionGrant grant = grants.get(connectionOrProtoId);
            if (grant == null || !grant.address.equals(packet.getAddress())
                    || System.nanoTime() > grant.expiresAtNanos) {
                sendError(packet, txId, "Expired or invalid connection ID");
                return;
            }

            byte[] infoHash = new byte[20];
            in.get(infoHash);
            byte[] peerId = new byte[20];
            in.get(peerId);
            in.getLong(); // downloaded
            long left = in.getLong();
            in.getLong(); // uploaded
            int event = in.getInt();
            int ipOverride = in.getInt();
            in.getInt(); // key
            int numWant = in.getInt();
            int peerPort = Short.toUnsignedInt(in.getShort());

            String swarmKey = HexFormat.of().formatHex(infoHash);
            String host = ipOverride == 0
                    ? packet.getAddress().getHostAddress()
                    : formatIpv4(ipOverride);
            PeerAddress addr = new PeerAddress(host, peerPort);
            Map<String, SwarmEntry> swarm = swarms.computeIfAbsent(swarmKey, k -> new ConcurrentHashMap<>());

            long now = System.nanoTime();
            if (event == EVENT_STOPPED) {
                swarm.remove(addr.key());
            } else {
                boolean isSeeder = (left == 0) || (event == EVENT_COMPLETED);
                swarm.put(addr.key(), new SwarmEntry(addr, isSeeder, now));
            }

            //collect active peers excluding stale entries and the announcing peer itself
            List<PeerAddress> peers = new ArrayList<>();
            int seeders=0;
            int leechers = 0;
            int limit = numWant <= 0 ? 50 : Math.min(numWant, 100);
            for (SwarmEntry entry : swarm.values()) {
                if (now - entry.lastSeenNanos > PEER_TTL_NANOS) {
                    swarm.remove(entry.address.key());
                    continue;
                }
                if (entry.seeder) {
                    seeders++;
                } else {
                    leechers++;
                }
                if (!entry.address.key().equals(addr.key()) && peers.size() < limit) {
                    peers.add(entry.address);
                }
            }

            ByteBuffer out = ByteBuffer.allocate(20 + peers.size() * 6);
            out.putInt(ACTION_ANNOUNCE);
            out.putInt(txId);
            out.putInt(15); // announce interval in seconds
            out.putInt(leechers);
            out.putInt(seeders);
            for (PeerAddress peer : peers) {
                out.put(peer.toCompactIpv4Bytes());
            }
            send(packet, out.array());
            return;
        }

        sendError(packet, txId, "Unsupported UDP tracker action: " + action);
    }

    private void sendError(DatagramPacket req, int txId, String message) throws IOException {
        byte[] msgBytes = message.getBytes();
        ByteBuffer out = ByteBuffer.allocate(8 + msgBytes.length);
        out.putInt(ACTION_ERROR);
        out.putInt(txId);
        out.put(msgBytes);
        send(req, out.array());
    }

    private void send(DatagramPacket req, byte[] payload) throws IOException {
        DatagramPacket resp = new DatagramPacket(payload, payload.length, req.getAddress(), req.getPort());
        socket.send(resp);
    }

    private static String formatIpv4(int ip) {
        return ((ip >>> 24) & 0xFF) + "."
                + ((ip >>> 16) & 0xFF) + "."
                + ((ip >>> 8) & 0xFF) + "."
                + (ip & 0xFF);
    }

    public int peerCount(byte[] infoHash) {
        Map<String, SwarmEntry> swarm = swarms.get(HexFormat.of().formatHex(Arrays.copyOf(infoHash, 20)));
        return swarm == null ? 0 : swarm.size();
    }

    @Override
    public void close() {
        running.set(false);
        socket.close();
        if (serveThread != null) {
            serveThread.interrupt();
        }
    }
}
