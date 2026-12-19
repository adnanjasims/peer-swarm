package dev.peerswarm.core;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Tit-for-Tat choking/unchoking scheduler with periodic optimistic unchoke.
 *
 * Each rechoke round keeps the top (maxUnchoked - 1) interested peers unchoked
 * based on recent transfer throughput (download rate when leeching, upload rate
 * when seeding) and rotates 1 optimistic slot every 3 rounds so newly joined
 * peers with 0 pieces can bootstrap into the swarm.
 */
public final class ChokingManager {

    public record PeerMetrics(String peerId, boolean peerInterested, double downloadBps, double uploadBps) {}

    private final int maxUnchoked;
    private int round = 0;
    private String optimisticPeerId = null;

    public ChokingManager(int maxUnchoked) {
        this.maxUnchoked = Math.max(2, maxUnchoked);
    }

    /**
     * Computes the exact set of peer IDs that should be unchoked for the next cycle.
     */
    public synchronized Set<String> selectUnchoked(List<PeerMetrics> peers, boolean localIsSeeder) {
        round++;
        List<PeerMetrics> interested = new ArrayList<>();
        for (PeerMetrics pm : peers) {
            if (pm.peerInterested()) {
                interested.add(pm);
            }
        }
        if (interested.isEmpty()) {
            optimisticPeerId = null;
            return Set.of();
        }

        // Leechers reward peers sending them bytes fastest; seeders reward fast recipients
        Comparator<PeerMetrics> rank = localIsSeeder
                ? Comparator.comparingDouble(PeerMetrics::uploadBps).reversed()
                : Comparator.comparingDouble(PeerMetrics::downloadBps).reversed();
        interested.sort(rank);

        int regularSlots = Math.max(1, maxUnchoked - 1);
        Set<String> unchoked = new HashSet<>();
        for (int i = 0; i < interested.size() && unchoked.size() < regularSlots; i++) {
            unchoked.add(interested.get(i).peerId());
        }

        //collect remaining choked-but-interested peers as optimistic unchoke candidates
        List<String> chokedInterested = new ArrayList<>();
        for (PeerMetrics pm : interested) {
            if (!unchoked.contains(pm.peerId())) {
                chokedInterested.add(pm.peerId());
            }
        }

        if (!chokedInterested.isEmpty()) {
            boolean keepCurrent = optimisticPeerId != null
                    && chokedInterested.contains(optimisticPeerId)
                    && (round % 3 != 1);
            if (!keepCurrent) {
                optimisticPeerId = chokedInterested.get(ThreadLocalRandom.current().nextInt(chokedInterested.size()));
            }
            unchoked.add(optimisticPeerId);
        } else {
            optimisticPeerId = null;
        }
        return unchoked;
    }

    public synchronized String currentOptimisticPeerId() {
        return optimisticPeerId;
    }
}
