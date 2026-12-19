package dev.peerswarm.core;

import java.nio.file.Path;

/**
 * Immutable configuration for a single PeerNode instance.
 */
public final class PeerConfig {

    private final String peerLabel;
    private final int listenPort;
    private final Path workDir;
    private final Path seedFile;
    private final String trackerHost;
    private final int trackerPort;
    private final long uploadLimitBytesPerSec;
    private final long downloadLimitBytesPerSec;
    private final int pipelineDepth;
    private final int maxUnchokedPeers;
    private final long rechokeIntervalMs;
    private final boolean verifyOnResume;
    private final double corruptBlockProbability;
    private final int strikeBanThreshold;

    private PeerConfig(Builder b) {
        this.peerLabel = b.peerLabel;
        this.listenPort = b.listenPort;
        this.workDir = b.workDir;
        this.seedFile = b.seedFile;
        this.trackerHost = b.trackerHost;
        this.trackerPort = b.trackerPort;
        this.uploadLimitBytesPerSec = b.uploadLimitBytesPerSec;
        this.downloadLimitBytesPerSec = b.downloadLimitBytesPerSec;
        this.pipelineDepth = b.pipelineDepth;
        this.maxUnchokedPeers = b.maxUnchokedPeers;
        this.rechokeIntervalMs = b.rechokeIntervalMs;
        this.verifyOnResume = b.verifyOnResume;
        this.corruptBlockProbability = b.corruptBlockProbability;
        this.strikeBanThreshold = b.strikeBanThreshold;
    }

    public static Builder builder(String peerLabel) {
        return new Builder(peerLabel);
    }

    public String peerLabel() { return peerLabel; }
    public int listenPort() { return listenPort; }
    public Path workDir() { return workDir; }
    public Path seedFile() { return seedFile; }
    public boolean isSeeder() { return seedFile != null; }
    public String trackerHost() { return trackerHost; }
    public int trackerPort() { return trackerPort; }
    public long uploadLimitBytesPerSec() { return uploadLimitBytesPerSec; }
    public long downloadLimitBytesPerSec() { return downloadLimitBytesPerSec; }
    public int pipelineDepth() { return pipelineDepth; }
    public int maxUnchokedPeers() { return maxUnchokedPeers; }
    public long rechokeIntervalMs() { return rechokeIntervalMs; }
    public boolean verifyOnResume() { return verifyOnResume; }
    public double corruptBlockProbability() { return corruptBlockProbability; }
    public boolean isRogue() { return corruptBlockProbability > 0.0; }
    public int strikeBanThreshold() { return strikeBanThreshold; }

    public static final class Builder {
        private final String peerLabel;
        private int listenPort = 0; // ephemeral port by default
        private Path workDir;
        private Path seedFile;
        private String trackerHost = "127.0.0.1";
        private int trackerPort = 0;
        private long uploadLimitBytesPerSec = 0;
        private long downloadLimitBytesPerSec = 0;
        private int pipelineDepth = 16;
        private int maxUnchokedPeers = 4;
        private long rechokeIntervalMs = 1500;
        private boolean verifyOnResume = true;
        private double corruptBlockProbability = 0.0;
        private int strikeBanThreshold = 1; // immediate ban on deterministic sole-source corruption

        private Builder(String peerLabel) {
            this.peerLabel = peerLabel;
        }

        public Builder listenPort(int port) { this.listenPort = port; return this; }
        public Builder workDir(Path dir) { this.workDir = dir; return this; }
        public Builder seedFile(Path file) { this.seedFile = file; return this; }
        public Builder tracker(String host, int port) { this.trackerHost = host; this.trackerPort = port; return this; }
        public Builder uploadLimitBytesPerSec(long bps) { this.uploadLimitBytesPerSec = bps; return this; }
        public Builder downloadLimitBytesPerSec(long bps) { this.downloadLimitBytesPerSec = bps; return this; }
        public Builder pipelineDepth(int depth) { this.pipelineDepth = depth; return this; }
        public Builder maxUnchokedPeers(int slots) { this.maxUnchokedPeers = slots; return this; }
        public Builder rechokeIntervalMs(long ms) { this.rechokeIntervalMs = ms; return this; }
        public Builder verifyOnResume(boolean v) { this.verifyOnResume = v; return this; }
        public Builder corruptBlockProbability(double p) { this.corruptBlockProbability = p; return this; }
        public Builder strikeBanThreshold(int t) { this.strikeBanThreshold = Math.max(1, t); return this; }

        public PeerConfig build() {
            if (seedFile == null && workDir == null) {
                throw new IllegalStateException("Either seedFile or workDir must be configured");
            }
            return new PeerConfig(this);
        }
    }
}
