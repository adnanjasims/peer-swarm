package dev.peerswarm.storage;

import dev.peerswarm.torrent.TorrentMeta;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.CRC32;

/**
 * Random-access disk storage with crash-safe bitfield journaling.
 *
 * Verified pieces are written directly to their exact byte offset via FileChannel
 * positional I/O so heap usage stays O(in-flight pieces) rather than O(file size).
 * The journal is persisted via write-temp + fsync + atomic rename with a CRC32
 * trailer so abrupt process crashes (kill -9) never corrupt resume state.
 */
public final class PieceStore implements Closeable {

    private static final int JOURNAL_MAGIC = 0x5053574D; // "PSWM"
    private static final int JOURNAL_VERSION = 1;

    private final TorrentMeta meta;
    private final Path dataFile;
    private final Path journalFile;
    private final FileChannel channel;
    private final boolean readOnly;
    private final Bitfield verifiedBitfield;
    private final AtomicInteger resumedPieces = new AtomicInteger(0);
    private final AtomicInteger commitsSinceSync = new AtomicInteger(0);
    private final Object journalLock = new Object();

    private PieceStore(TorrentMeta meta, Path dataFile, Path journalFile, FileChannel channel, boolean readOnly, Bitfield bitfield, int resumed) {
        this.meta = meta;
        this.dataFile = dataFile;
        this.journalFile = journalFile;
        this.channel = channel;
        this.readOnly = readOnly;
        this.verifiedBitfield = bitfield;
        this.resumedPieces.set(resumed);
    }

    /**
     * Opens an existing seed file in read-only mode after verifying its size.
     */
    public static PieceStore openForSeeding(TorrentMeta meta, Path sourceFile) throws IOException {
        if (!Files.isRegularFile(sourceFile)) {
            throw new IOException("Seed file missing: " + sourceFile);
        }
        if (Files.size(sourceFile) != meta.fileLength()) {
            throw new IOException("Seed file size mismatch for " + sourceFile);
        }
        FileChannel ch = FileChannel.open(sourceFile, StandardOpenOption.READ);
        Path journalPath = sourceFile.resolveSibling(sourceFile.getFileName() + ".swarm.journal");
        return new PieceStore(meta, sourceFile, journalPath, ch, true, Bitfield.full(meta.pieceCount()), meta.pieceCount());
    }

    /**
     * Opens or resumes a leecher target file inside workDir.
     *
     * If a valid journal exists, every claimed piece is optionally re-checked
     * against disk bounds so resume starts with zero wasted downloads of already
     * verified pieces.
     */
    public static PieceStore openOrResume(TorrentMeta meta, Path workDir, boolean verifyOnResume) throws IOException {
        Files.createDirectories(workDir);
        Path dataPath = workDir.resolve(meta.fileName());
        Path journalPath = workDir.resolve(meta.fileName() + ".swarm.journal");

        FileChannel ch = FileChannel.open(
                dataPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );

        //Pre-size the sparse target file so positional writes never race on EOF extension
        if (ch.size() < meta.fileLength()) {
            ByteBuffer zero = ByteBuffer.wrap(new byte[]{0});
            ch.write(zero, meta.fileLength() - 1);
        }

        Bitfield bf = loadJournalIfValid(meta, journalPath);
        int resumed = 0;
        if (bf != null) {
            if (verifyOnResume) {
                // Re-hash every piece marked complete in the journal to guard against torn writes
                for (int i = 0; i < meta.pieceCount(); i++) {
                    if (bf.has(i)) {
                        byte[] diskBytes = readRange(ch, meta.pieceOffset(i), meta.pieceLength(i));
                        if (!meta.verifyPiece(i, diskBytes)) {
                            bf.clear(i);
                        } else {
                            resumed++;
                        }
                    }
                }
            } else {
                resumed = bf.count();
            }
        } else {
            bf = new Bitfield(meta.pieceCount());
        }

        return new PieceStore(meta, dataPath, journalPath, ch, false, bf, resumed);
    }

    /**
     * Verifies a fully assembled piece against its SHA-256 digest and commits it
     * to disk + crash-safe journal. Returns false if verification fails.
     */
    public boolean verifyAndCommitPiece(int pieceIndex, byte[] pieceData) throws IOException {
        if (!meta.verifyPiece(pieceIndex, pieceData)) {
            return false;
        }
        long offset = meta.pieceOffset(pieceIndex);
        writeFully(channel, pieceData, offset);
        // Periodic channel fsync avoids macOS APFS per-piece stalls while resume re-verifies hashes
        if (commitsSinceSync.incrementAndGet() % 8 == 0) {
            channel.force(false);
        }
        if (verifiedBitfield.set(pieceIndex)) {
            if (verifiedBitfield.isComplete()) {
                channel.force(false);
            }
            persistJournal();
        }
        return true;
    }

    /**
     * Reads a sub-block directly from disk for serving an incoming REQUEST frame.
     */
    public byte[] readBlock(int pieceIndex, int begin, int length) throws IOException {
        if (!verifiedBitfield.has(pieceIndex)) {
            throw new IllegalStateException("Attempted to read unverified piece " + pieceIndex);
        }
        int pieceLen = meta.pieceLength(pieceIndex);
        if (begin < 0 || length <= 0 || begin + length > pieceLen) {
            throw new IllegalArgumentException(
                    "Block bounds out of range: piece=" + pieceIndex + " begin=" + begin + " len=" + length);
        }
        long fileOffset = meta.pieceOffset(pieceIndex) + begin;
        return readRange(channel, fileOffset, length);
    }

    public Bitfield bitfield() {
        return verifiedBitfield;
    }

    public int resumedPieceCount() {
        return resumedPieces.get();
    }

    public Path dataFile() {
        return dataFile;
    }

    public Path journalFile() {
        return journalFile;
    }

    /**
     * Atomically writes the bitfield journal using a temp sibling and ATOMIC_MOVE.
     */
    public void persistJournal() throws IOException {
        synchronized (journalLock) {
            byte[] rawBits = verifiedBitfield.toBytes();
            byte[] infoHash = meta.infoHash();
            Path tmp = journalFile.resolveSibling(journalFile.getFileName() + ".tmp");

            CRC32 crc = new CRC32();
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(tmp))) {
                out.writeInt(JOURNAL_MAGIC);
                out.writeInt(JOURNAL_VERSION);
                out.write(infoHash);
                out.writeInt(meta.pieceCount());
                out.writeInt(rawBits.length);
                out.write(rawBits);

                crc.update(infoHash);
                crc.update(rawBits);
                out.writeLong(crc.getValue());
                out.flush();
            }

            try {
                Files.move(tmp, journalFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicUnsupported) {
                Files.move(tmp, journalFile, StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }

    private static Bitfield loadJournalIfValid(TorrentMeta meta, Path journalPath) {
        if (!Files.isRegularFile(journalPath)) {
            return null;
        }
        try (DataInputStream in = new DataInputStream(Files.newInputStream(journalPath))) {
            int magic = in.readInt();
            int version = in.readInt();
            if (magic != JOURNAL_MAGIC || version != JOURNAL_VERSION) {
                return null;
            }
            byte[] storedHash = new byte[20];
            in.readFully(storedHash);
            if (!Arrays.equals(storedHash, meta.infoHash())) {
                return null;
            }
            int pieceCount = in.readInt();
            if (pieceCount != meta.pieceCount()) {
                return null;
            }
            int rawLen = in.readInt();
            if (rawLen != (pieceCount + 7) / 8) {
                return null;
            }
            byte[] rawBits = new byte[rawLen];
            in.readFully(rawBits);
            long storedCrc = in.readLong();

            CRC32 crc = new CRC32();
            crc.update(storedHash);
            crc.update(rawBits);
            if (crc.getValue() != storedCrc) {
                return null;
            }
            return Bitfield.fromBytes(rawBits, pieceCount);
        } catch (IOException | IllegalArgumentException corrupted) {
            return null;
        }
    }

    private static void writeFully(FileChannel ch, byte[] data, long position) throws IOException {
        ByteBuffer buf = ByteBuffer.wrap(data);
        long pos=position;
        while (buf.hasRemaining()) {
            int written = ch.write(buf, pos);
            pos += written;
        }
    }

    private static byte[] readRange(FileChannel ch, long position, int length) throws IOException {
        byte[] out = new byte[length];
        ByteBuffer buf = ByteBuffer.wrap(out);
        long pos = position;
        while (buf.hasRemaining()) {
            int n = ch.read(buf, pos);
            if (n < 0) {
                throw new IOException("Unexpected EOF reading piece store at offset " + pos);
            }
            pos += n;
        }
        return out;
    }

    @Override
    public void close() throws IOException {
        if (!readOnly && channel.isOpen()) {
            channel.force(false);
        }
        channel.close();
    }
}
