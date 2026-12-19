package dev.peerswarm.net;

import java.util.concurrent.locks.LockSupport;

/**
 * Lock-minimized token-bucket rate limiter for bounding peer bandwidth.
 *
 * A rateBytesPerSec of 0 or less disables throttling. Tokens accumulate smoothly
 * using monotonic System.nanoTime() so asymmetric links (e.g. 2 MB/s vs 16 MB/s)
 * can be simulated accurately without burning CPU in busy-wait loops.
 */
public final class TokenBucket {

    private final long rateBytesPerSec;
    private final double capacityBytes;
    private double availableTokens;
    private long lastRefillNanos;

    public TokenBucket(long rateBytesPerSec) {
        this(rateBytesPerSec, Math.max(rateBytesPerSec / 10, 64 * 1024));
    }

    public TokenBucket(long rateBytesPerSec, long burstBytes) {
        this.rateBytesPerSec = rateBytesPerSec;
        this.capacityBytes = Math.max(burstBytes, 32 * 1024);
        this.availableTokens = this.capacityBytes;
        this.lastRefillNanos = System.nanoTime();
    }

    public static TokenBucket unlimited() {
        return new TokenBucket(0, 0);
    }

    public boolean isUnlimited() {
        return rateBytesPerSec <= 0;
    }

    public long rateBytesPerSec() {
        return rateBytesPerSec;
    }

    /**
     * Blocks the calling thread (or virtual thread) until 'bytes' tokens are
     * available. Respects thread interruption for clean peer shutdown.
     */
    public void acquire(int bytes) throws InterruptedException {
        if (rateBytesPerSec <= 0 || bytes <= 0) {
            return;
        }
        while (true) {
            long waitNanos;
            synchronized (this) {
                refillLocked();
                if (availableTokens >= bytes) {
                    availableTokens -= bytes;
                    return;
                }
                double deficit = bytes - availableTokens;
                //reserve tokens up front when deficit is smaller than one refill slice
                waitNanos = (long) Math.ceil((deficit / rateBytesPerSec) * 1_000_000_000.0);
            }
            if (waitNanos > 0) {
                LockSupport.parkNanos(Math.min(waitNanos, 25_000_000L));
                if (Thread.interrupted()) {
                    throw new InterruptedException("Interrupted while waiting for bandwidth tokens");
                }
            }
        }
    }

    private void refillLocked() {
        long now = System.nanoTime();
        long elapsed = now - lastRefillNanos;
        if (elapsed > 0) {
            double added = (elapsed / 1_000_000_000.0) * rateBytesPerSec;
            availableTokens = Math.min(capacityBytes, availableTokens + added);
            lastRefillNanos = now;
        }
    }
}
