# PeerSwarm

Zero-dependency BitTorrent-compatible peer-to-peer content distribution engine written in Java 21.

PeerSwarm implements raw TCP binary wire framing (BEP 0003), UDP tracker peer discovery (BEP 0015), rarest-first and endgame scheduling, tit-for-tat choking/unchoking, random-access disk I/O with crash-safe CRC32 journaling, per-piece SHA-256 verification, and Byzantine peer banning.

## Architecture

- `dev.peerswarm.bencode`: Strict BEP 0003 Bencode encoder/decoder with raw-byte dictionary key sorting and zero-reencode `info` slice extraction.
- `dev.peerswarm.torrent`: `.torrent` metainfo builder and parser combining standard 20-byte SHA-1 `info_hash` wire compatibility with 32-byte per-piece SHA-256 verification digests.
- `dev.peerswarm.protocol`: Binary TCP wire codec (`Handshake`, `KEEP_ALIVE`, `CHOKE`, `UNCHOKE`, `INTERESTED`, `NOT_INTERESTED`, `HAVE`, `BITFIELD`, `REQUEST`, `PIECE`, `CANCEL`) with a hard `1 MiB` frame cap to block heap-exhaustion frames.
- `dev.peerswarm.tracker`: Raw `DatagramSocket` BEP 0015 UDP tracker server and retrying client (Connect + Announce with compact 6-byte IPv4/port peer lists).
- `dev.peerswarm.storage`: Positional `FileChannel` `PieceStore` and MSB-first `Bitfield` backed by an atomic temp-file + rename CRC32 journal (`*.swarm.journal`) for `kill -9` resume recovery.
- `dev.peerswarm.core`: Java 21 virtual-thread `PeerNode` and `PeerConnection` with separated control/data outbound queues, deterministic `peerId` collision tie-breaking, rarest-first + piece-affinity + endgame `CANCEL` scheduling (`PieceSelector`), and EWMA tit-for-tat + optimistic unchoking (`ChokingManager`).
- `dev.peerswarm.net`: Monotonic `TokenBucket` bandwidth limiter for simulating asymmetric upload/download links.
- `dev.peerswarm.ui`: Live ANSI terminal piece-propagation heatmap (`SwarmHeatmapRenderer`).
- `dev.peerswarm.bench`: Apples-to-apples raw-socket `CentralizedHttpBaseline` and automated throughput, Byzantine chaos, and crash-resume `BenchmarkRunner`.

## Verified Benchmarks

Measured locally on macOS (Apple Silicon, OpenJDK 21, 12.0 MiB synthetic payload, 128 KiB pieces, 4.0 MB/s per-node upload cap):

| Scenario | Metric | Result |
|---|---|---|
| **Throughput Scaling (12 Leechers)** | Centralized HTTP/1.1 fan-out | 4.01 MB/s aggregate (35.9s p99) |
| **Throughput Scaling (12 Leechers)** | PeerSwarm P2P swarm | **28.30 MB/s aggregate (5.1s p99)** |
| **Throughput Scaling (12 Leechers)** | Speedup vs. HTTP baseline | **7.06x** |
| **Memory Footprint** | Peak heap per peer | **9.27 MB** (`< 10 MB`) |
| **Byzantine Chaos (10 Honest + 2 Rogue)** | Byte integrity across all honest peers | **100% SHA-256 match** |
| **Byzantine Chaos (10 Honest + 2 Rogue)** | Corrupt pieces rejected / ban latency | **20 rejected** (1 per rogue per peer), **1 ms median ban** |
| **Crash & Resume (Abrupt Stop)** | Verified pieces recovered / wasted bytes | **43 pieces recovered**, **0 bytes re-downloaded** |

## Quick Start

Requires Java 21+ and Maven 3.9+ (zero runtime dependencies; JUnit 5 is test-only).

```bash
#run the full 27-test JUnit 5 and chaos suite
mvn test

#build executable jar
mvn -DskipTests package

#run the live 10-peer ANSI terminal heatmap demo (asymmetric links + 1 rogue peer)
./scripts/run.sh demo

#run the full benchmark and chaos report (P2P vs HTTP, Byzantine peers, crash-resume)
./scripts/run.sh bench
```

### Standalone Multi-Process Mode

```bash
#1. create a .torrent from any local file
java -cp target/peer-swarm-1.0.0.jar dev.peerswarm.SwarmCli create-torrent sample.bin sample.torrent

#2. start the BEP 15 UDP tracker
java -cp target/peer-swarm-1.0.0.jar dev.peerswarm.SwarmCli tracker 6969

#3. start a seeder
java -cp target/peer-swarm-1.0.0.jar dev.peerswarm.SwarmCli seed sample.torrent sample.bin 6969 7001

#4. start a leecher (safe to kill -9 mid-transfer and re-run to resume from journal)
java -cp target/peer-swarm-1.0.0.jar dev.peerswarm.SwarmCli leech sample.torrent ./out-peer1 6969 7002 127.0.0.1:7001
```

## Testing Notes

All tests and benchmarks use deterministic synthetic binary blobs generated locally via `TorrentMeta.generateSyntheticFile` over loopback sockets (`127.0.0.1`). No external files or third-party networking libraries are required.
