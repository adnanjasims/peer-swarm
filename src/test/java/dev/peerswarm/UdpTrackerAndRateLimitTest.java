package dev.peerswarm;

import dev.peerswarm.net.PeerAddress;
import dev.peerswarm.net.TokenBucket;
import dev.peerswarm.protocol.PeerMessage;
import dev.peerswarm.tracker.UdpTrackerClient;
import dev.peerswarm.tracker.UdpTrackerServer;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class UdpTrackerAndRateLimitTest {

    @Test
    void udpTrackerConnectAnnounceAndStopFlow() throws Exception {
        byte[] infoHash = new byte[20];
        infoHash[0] = 0x5A;
        byte[] peerA = PeerMessage.formatPeerId("peerA");
        byte[] peerB = PeerMessage.formatPeerId("peerB");

        try (UdpTrackerServer server = new UdpTrackerServer(0)) {
            server.start();
            UdpTrackerClient client = new UdpTrackerClient("127.0.0.1", server.port());

            // Peer A announces as a seeder (left = 0)
            UdpTrackerClient.AnnounceResponse respA = client.announce(
                    infoHash, peerA, 50001, 0, 0, 0, UdpTrackerServer.EVENT_STARTED);
            assertEquals(1, respA.seeders());
            assertEquals(0, respA.leechers());
            assertTrue(respA.peers().isEmpty()); // tracker must omit self

            // Peer B announces as a leecher and discovers Peer A in compact 6-byte format
            UdpTrackerClient.AnnounceResponse respB = client.announce(
                    infoHash, peerB, 50002, 0, 1024, 0, UdpTrackerServer.EVENT_STARTED);
            assertEquals(1, respB.seeders());
            assertEquals(1, respB.leechers());
            assertEquals(1, respB.peers().size());
            assertEquals(50001, respB.peers().get(0).port());

            // Peer A stops -> swarm drops to 1 peer
            client.announce(infoHash, peerA, 50001, 0, 0, 0, UdpTrackerServer.EVENT_STOPPED);
            assertEquals(1, server.peerCount(infoHash));
        }
    }

    @Test
    void compactPeerAddressRoundTripsIpv4AndPort() throws Exception {
        PeerAddress addr = new PeerAddress("127.0.0.1", 6881);
        byte[] compact = addr.toCompactIpv4Bytes();
        assertEquals(6, compact.length);
        PeerAddress decoded = PeerAddress.fromCompactIpv4Bytes(compact, 0);
        assertEquals(addr, decoded);
    }

    @Test
    void tokenBucketEnforcesBandwidthCeiling() throws Exception {
        // 500 KB/s rate with 32 KB initial burst -> transferring 200 KB should take >= ~250ms
        long rate = 500_000;
        TokenBucket bucket = new TokenBucket(rate, 32_768);
        long t0 = System.nanoTime();
        for (int i=0; i < 12; i++) {
            bucket.acquire(16_384);
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertTrue(elapsedMs >= 200, "Expected rate limiter pacing >= 200ms, got " + elapsedMs + "ms");
    }
}
