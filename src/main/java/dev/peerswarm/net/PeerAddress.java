package dev.peerswarm.net;

import java.net.InetAddress;
import java.net.UnknownHostException;

/**
 * Compact IPv4/host endpoint for swarm peer discovery.
 */
public record PeerAddress(String host, int port) {

    public PeerAddress {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("host must not be blank");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("Invalid TCP port: " + port);
        }
    }

    public byte[] toCompactIpv4Bytes() throws UnknownHostException {
        byte[] ip = InetAddress.getByName(host).getAddress();
        if (ip.length != 4) {
            throw new IllegalArgumentException("Compact BEP 15 format requires IPv4 address, got " + host);
        }
        byte[] out = new byte[6];
        System.arraycopy(ip, 0, out, 0, 4);
        out[4] = (byte) ((port >>> 8) & 0xFF);
        out[5] = (byte) (port & 0xFF);
        return out;
    }

    public static PeerAddress fromCompactIpv4Bytes(byte[] buf, int offset) {
        String ip = (buf[offset] & 0xFF) + "."
                + (buf[offset + 1] & 0xFF) + "."
                + (buf[offset + 2] & 0xFF) + "."
                + (buf[offset + 3] & 0xFF);
        int port = ((buf[offset + 4] & 0xFF) << 8) | (buf[offset + 5] & 0xFF);
        return new PeerAddress(ip, port);
    }

    public String key() {
        return host + ":" + port;
    }
}
