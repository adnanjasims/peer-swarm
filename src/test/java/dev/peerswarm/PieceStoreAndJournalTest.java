package dev.peerswarm;

import dev.peerswarm.storage.PieceStore;
import dev.peerswarm.torrent.TorrentMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.*;

class PieceStoreAndJournalTest {

    @Test
    void commitsVerifiedPiecesAndRejectsCorruptOnes(@TempDir Path tmp) throws Exception {
        Path src = tmp.resolve("orig.bin");
        TorrentMeta.generateSyntheticFile(src, 131_072, 101L);
        TorrentMeta meta = TorrentMeta.createFromFile(src, "udp://127.0.0.1:6969", 32_768);
        byte[] allBytes = Files.readAllBytes(src);

        Path workDir = tmp.resolve("leech");
        try (PieceStore store = PieceStore.openOrResume(meta, workDir, true)) {
            byte[] p0 = slice(allBytes, 0, 32_768);
            assertTrue(store.verifyAndCommitPiece(0, p0));
            assertTrue(store.bitfield().has(0));

            byte[] badP1 = slice(allBytes, 32_768, 32_768);
            badP1[100] ^= 0x7F;
            assertFalse(store.verifyAndCommitPiece(1, badP1));
            assertFalse(store.bitfield().has(1));

            // Confirm random-access block read returns exact bytes from disk
            byte[] block = store.readBlock(0, 16_384, 16_384);
            assertArrayEquals(slice(allBytes, 16_384, 16_384), block);
        }
    }

    @Test
    void reloadsCrashSafeJournalAndDetectsTornDiskWrites(@TempDir Path tmp) throws Exception {
        Path src = tmp.resolve("journal.bin");
        TorrentMeta.generateSyntheticFile(src, 131_072, 202L);
        TorrentMeta meta = TorrentMeta.createFromFile(src, "udp://127.0.0.1:6969", 32_768);
        byte[] allBytes = Files.readAllBytes(src);

        Path workDir = tmp.resolve("resume_dir");
        try (PieceStore store = PieceStore.openOrResume(meta, workDir, true)) {
            assertTrue(store.verifyAndCommitPiece(0, slice(allBytes, 0, 32_768)));
            assertTrue(store.verifyAndCommitPiece(2, slice(allBytes, 2 * 32_768, 32_768)));
        }

        // Clean resume recovers both verified pieces
        try (PieceStore resumed = PieceStore.openOrResume(meta, workDir, true)) {
            assertEquals(2, resumed.resumedPieceCount());
            assertTrue(resumed.bitfield().has(0));
            assertTrue(resumed.bitfield().has(2));
            assertFalse(resumed.bitfield().has(1));
        }

        //Simulate a torn write on piece 2 in the underlying data file
        Path dataFile = workDir.resolve(meta.fileName());
        try (FileChannel ch = FileChannel.open(dataFile, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(new byte[]{0x00, 0x00, 0x00, 0x00}), meta.pieceOffset(2) + 512);
        }

        try (PieceStore afterTear = PieceStore.openOrResume(meta, workDir, true)) {
            assertEquals(1, afterTear.resumedPieceCount());
            assertTrue(afterTear.bitfield().has(0));
            assertFalse(afterTear.bitfield().has(2));
        }
    }

    @Test
    void corruptJournalCrcFallsBackSafelyToEmptyBitfield(@TempDir Path tmp) throws Exception {
        Path src = tmp.resolve("crc.bin");
        TorrentMeta.generateSyntheticFile(src, 65_536, 303L);
        TorrentMeta meta = TorrentMeta.createFromFile(src, "udp://127.0.0.1:6969", 32_768);
        byte[] allBytes = Files.readAllBytes(src);

        Path workDir = tmp.resolve("crc_dir");
        Path journalFile;
        try (PieceStore store = PieceStore.openOrResume(meta, workDir, true)) {
            assertTrue(store.verifyAndCommitPiece(0, slice(allBytes, 0, 32_768)));
            journalFile = store.journalFile();
        }

        // Flip a byte inside the journal file to invalidate CRC32 trailer
        byte[] rawJournal = Files.readAllBytes(journalFile);
        rawJournal[rawJournal.length - 1] ^= 0xFF;
        Files.write(journalFile, rawJournal);

        try (PieceStore reopened = PieceStore.openOrResume(meta, workDir, true)) {
            assertEquals(0, reopened.bitfield().count());
        }
    }

    private static byte[] slice(byte[] src, int off, int len) {
        byte[] out = new byte[len];
        System.arraycopy(src, off, out, 0, len);
        return out;
    }
}
