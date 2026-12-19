package dev.peerswarm.torrent;

import dev.peerswarm.bencode.Bencode;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.SplittableRandom;

/**
 * Immutable torrent metainfo descriptor.
 *
 * Keeps standard BEP 3 wire compatibility via the 20-byte SHA-1 infoHash while
 * storing 32-byte SHA-256 digests per piece for strong content verification.
 */
public final class TorrentMeta {

    public static final int DEFAULT_PIECE_LENGTH = 256 * 1024; // 256 KiB pieces
    public static final int DEFAULT_BLOCK_SIZE = 16 * 1024;    // 16 KiB BEP 3 sub-blocks
    public static final int SHA1_LEN = 20;
    public static final int SHA256_LEN = 32;

    private final String announce;
    private final String fileName;
    private final long fileLength;
    private final int pieceLength;
    private final byte[] infoHash;
    private final byte[][] pieceSha256Hashes;
    private final byte[][] pieceSha1Hashes;

    public TorrentMeta(
            String announce,
            String fileName,
            long fileLength,
            int pieceLength,
            byte[] infoHash,
            byte[][] pieceSha256Hashes,
            byte[][] pieceSha1Hashes
    ) {
        if (fileLength <= 0) {
            throw new IllegalArgumentException("fileLength must be positive");
        }
        if (pieceLength <= 0) {
            throw new IllegalArgumentException("pieceLength must be positive");
        }
        if (infoHash.length != SHA1_LEN) {
            throw new IllegalArgumentException("infoHash must be 20 bytes");
        }
        this.announce = announce;
        this.fileName = fileName;
        this.fileLength = fileLength;
        this.pieceLength = pieceLength;
        this.infoHash = infoHash.clone();
        this.pieceSha256Hashes = deepCopy(pieceSha256Hashes);
        this.pieceSha1Hashes = deepCopy(pieceSha1Hashes);
    }

    public static TorrentMeta createFromFile(Path file, String announceUrl, int pieceLength) throws IOException {
        if (!Files.isRegularFile(file)) {
            throw new IllegalArgumentException("Source payload does not exist: " + file);
        }
        long fileSize = Files.size(file);
        if (fileSize <= 0) {
            throw new IllegalArgumentException("Source payload is empty");
        }
        int pieceCount = (int) ((fileSize + pieceLength - 1) / pieceLength);
        byte[][] sha256List = new byte[pieceCount][];
        byte[][] sha1List = new byte[pieceCount][];

        byte[] concatSha256 = new byte[pieceCount * SHA256_LEN];
        byte[] concatSha1 = new byte[pieceCount * SHA1_LEN];
        byte[] buffer = new byte[pieceLength];

        //stream through the file once so multi-gigabyte files never blow heap
        try (InputStream in = Files.newInputStream(file)) {
            for (int i = 0; i < pieceCount; i++) {
                int expected = (int) Math.min(pieceLength, fileSize - (long) i * pieceLength);
                int read = readFully(in, buffer, expected);
                if (read != expected) {
                    throw new IOException("Unexpected EOF while hashing piece " + i);
                }
                byte[] d256 = sha256(buffer, 0, read);
                byte[] d1 = sha1(buffer, 0, read);
                sha256List[i] = d256;
                sha1List[i] = d1;
                System.arraycopy(d256, 0, concatSha256, i * SHA256_LEN, SHA256_LEN);
                System.arraycopy(d1, 0, concatSha1, i * SHA1_LEN, SHA1_LEN);
            }
        }

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("name", file.getFileName().toString());
        info.put("length", fileSize);
        info.put("piece length", (long) pieceLength);
        info.put("pieces", concatSha1);
        info.put("pieces sha256", concatSha256);

        byte[] encodedInfo = Bencode.encode(info);
        byte[] infoHash = sha1(encodedInfo, 0, encodedInfo.length);

        return new TorrentMeta(
                announceUrl,
                file.getFileName().toString(),
                fileSize,
                pieceLength,
                infoHash,
                sha256List,
                sha1List
        );
    }

    public byte[] toBencode() {
        byte[] concatSha1 = new byte[pieceSha1Hashes.length * SHA1_LEN];
        byte[] concatSha256 = new byte[pieceSha256Hashes.length * SHA256_LEN];
        for (int i = 0; i < pieceSha1Hashes.length; i++) {
            System.arraycopy(pieceSha1Hashes[i], 0, concatSha1, i * SHA1_LEN, SHA1_LEN);
            System.arraycopy(pieceSha256Hashes[i], 0, concatSha256, i * SHA256_LEN, SHA256_LEN);
        }

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("name", fileName);
        info.put("length", fileLength);
        info.put("piece length", (long) pieceLength);
        info.put("pieces", concatSha1);
        info.put("pieces sha256", concatSha256);

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("announce", announce);
        root.put("info", info);
        return Bencode.encode(root);
    }

    public static TorrentMeta fromBencode(byte[] data) {
        Map<String, Object> root = Bencode.asDict(Bencode.decode(data));
        String announce = root.containsKey("announce") ? Bencode.asString(root.get("announce")) : "";
        Map<String, Object> info = Bencode.asDict(root.get("info"));

        byte[] rawInfo = Bencode.extractRawDictValue(data, "info");
        byte[] infoHash = sha1(rawInfo, 0, rawInfo.length);

        String name = Bencode.asString(info.get("name"));
        long length = Bencode.asLong(info.get("length"));
        int pieceLen = (int) Bencode.asLong(info.get("piece length"));
        int pieceCount = (int) ((length + pieceLen - 1) / pieceLen);

        byte[] rawSha1 = Bencode.asBytes(info.get("pieces"));
        if (rawSha1.length != pieceCount * SHA1_LEN) {
            throw new IllegalArgumentException("Corrupt SHA-1 piece table length");
        }
        byte[][] sha1List = new byte[pieceCount][SHA1_LEN];
        for (int i = 0; i < pieceCount; i++) {
            System.arraycopy(rawSha1, i * SHA1_LEN, sha1List[i], 0, SHA1_LEN);
        }

        byte[][] sha256List;
        if (info.containsKey("pieces sha256")) {
            byte[] rawSha256 = Bencode.asBytes(info.get("pieces sha256"));
            if (rawSha256.length != pieceCount * SHA256_LEN) {
                throw new IllegalArgumentException("Corrupt SHA-256 piece table length");
            }
            sha256List = new byte[pieceCount][SHA256_LEN];
            for (int i=0; i < pieceCount; i++) {
                System.arraycopy(rawSha256, i * SHA256_LEN, sha256List[i], 0, SHA256_LEN);
            }
        } else {
            //fallback when loading a pure BEP 3 file without extended SHA-256 hashes
            sha256List = new byte[0][];
        }

        return new TorrentMeta(announce, name, length, pieceLen, infoHash, sha256List, sha1List);
    }

    public static TorrentMeta load(Path torrentPath) throws IOException {
        return fromBencode(Files.readAllBytes(torrentPath));
    }

    public void save(Path torrentPath) throws IOException {
        Files.write(torrentPath, toBencode());
    }

    /**
     * Generates a deterministic synthetic binary file for reproducible benchmarks
     * and tests without relying on external payloads.
     */
    public static byte[] generateSyntheticFile(Path target, long sizeBytes, long seed) throws IOException {
        Files.createDirectories(target.toAbsolutePath().getParent());
        SplittableRandom rng = new SplittableRandom(seed);
        MessageDigest fileDigest = newDigest("SHA-256");
        byte[] chunk = new byte[64 * 1024];
        long remaining = sizeBytes;
        try (OutputStream out = Files.newOutputStream(target)) {
            while (remaining > 0) {
                int n = (int) Math.min(chunk.length, remaining);
                rng.nextBytes(chunk);
                out.write(chunk, 0, n);
                fileDigest.update(chunk, 0, n);
                remaining -= n;
            }
        }
        return fileDigest.digest();
    }

    public static byte[] sha256File(Path file) throws IOException {
        MessageDigest digest = newDigest("SHA-256");
        byte[] buf = new byte[64 * 1024];
        try (InputStream in = Files.newInputStream(file)) {
            int n;
            while ((n = in.read(buf)) != -1) {
                digest.update(buf, 0, n);
            }
        }
        return digest.digest();
    }

    public boolean verifyPiece(int pieceIndex, byte[] pieceData) {
        int expectedLen = pieceLength(pieceIndex);
        if (pieceData == null || pieceData.length != expectedLen) {
            return false;
        }
        if (pieceSha256Hashes.length > 0) {
            return Arrays.equals(pieceSha256Hashes[pieceIndex], sha256(pieceData, 0, pieceData.length));
        }
        return Arrays.equals(pieceSha1Hashes[pieceIndex], sha1(pieceData, 0, pieceData.length));
    }

    public int pieceCount() {
        return pieceSha1Hashes.length;
    }

    public int pieceLength(int pieceIndex) {
        if (pieceIndex < 0 || pieceIndex >= pieceCount()) {
            throw new IndexOutOfBoundsException("Invalid piece index: " + pieceIndex);
        }
        if (pieceIndex == pieceCount() - 1) {
            long rem = fileLength % pieceLength;
            return rem == 0 ? pieceLength : (int) rem;
        }
        return pieceLength;
    }

    public long pieceOffset(int pieceIndex) {
        return (long) pieceIndex * pieceLength;
    }

    public String announce() {
        return announce;
    }

    public String fileName() {
        return fileName;
    }

    public long fileLength() {
        return fileLength;
    }

    public int nominalPieceLength() {
        return pieceLength;
    }

    public byte[] infoHash() {
        return infoHash.clone();
    }

    public String infoHashHex() {
        return HexFormat.of().formatHex(infoHash);
    }

    public boolean hasSha256Hashes() {
        return pieceSha256Hashes.length == pieceCount();
    }

    public static byte[] sha256(byte[] data, int offset, int len) {
        MessageDigest md = newDigest("SHA-256");
        md.update(data, offset, len);
        return md.digest();
    }

    public static byte[] sha1(byte[] data, int offset, int len) {
        MessageDigest md = newDigest("SHA-1");
        md.update(data, offset, len);
        return md.digest();
    }

    private static MessageDigest newDigest(String algo) {
        try {
            return MessageDigest.getInstance(algo);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Missing standard JCA algorithm: " + algo, e);
        }
    }

    private static int readFully(InputStream in, byte[] buf, int len) throws IOException {
        int total = 0;
        while (total < len) {
            int n = in.read(buf, total, len - total);
            if (n < 0) {
                break;
            }
            total += n;
        }
        return total;
    }

    private static byte[][] deepCopy(byte[][] src) {
        byte[][] copy = new byte[src.length][];
        for (int i = 0; i < src.length; i++) {
            copy[i] = src[i].clone();
        }
        return copy;
    }
}
