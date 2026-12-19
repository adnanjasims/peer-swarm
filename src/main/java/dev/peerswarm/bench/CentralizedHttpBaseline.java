package dev.peerswarm.bench;

import dev.peerswarm.net.TokenBucket;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Minimal raw-socket HTTP/1.1 file server sharing one global upload TokenBucket.
 *
 * Used as an apples-to-apples centralized fan-out baseline against PeerSwarm
 * under the exact same server upload cap and concurrent client count.
 */
public final class CentralizedHttpBaseline implements Closeable {

    public record HttpBenchmarkResult(
            int clientCount,
            long payloadBytes,
            long elapsedMs,
            double aggregateThroughputMbps,
            long p99ClientMs
    ) {}

    private final Path payloadFile;
    private final long fileLength;
    private final TokenBucket sharedUploadBucket;
    private final ServerSocket serverSocket;
    private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean running = new AtomicBoolean(true);

    public CentralizedHttpBaseline(Path payloadFile, long serverUploadCapBytesPerSec) throws IOException {
        this.payloadFile = payloadFile;
        this.fileLength = Files.size(payloadFile);
        this.sharedUploadBucket = new TokenBucket(serverUploadCapBytesPerSec);
        this.serverSocket = new ServerSocket(0, 128, InetAddress.getLoopbackAddress());
        pool.submit(this::acceptLoop);
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                Socket client = serverSocket.accept();
                pool.submit(() -> handleClient(client));
            } catch (IOException ignored) {
            }
        }
    }

    private void handleClient(Socket client) {
        try (Socket sock = client;
             BufferedReader reader = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.US_ASCII));
             OutputStream out = sock.getOutputStream();
             InputStream fileIn = new BufferedInputStream(Files.newInputStream(payloadFile), 64 * 1024)) {

            //consume minimal HTTP request headers
            String line;
            while ((line = reader.readLine()) != null && !line.isEmpty()) {
                // drain request lines
            }

            String header = "HTTP/1.1 200 OK\r\n"
                    + "Content-Length: " + fileLength + "\r\n"
                    + "Connection: close\r\n\r\n";
            out.write(header.getBytes(StandardCharsets.US_ASCII));

            byte[] buf = new byte[16 * 1024];
            int n;
            while ((n = fileIn.read(buf)) != -1 && running.get()) {
                sharedUploadBucket.acquire(n);
                out.write(buf, 0, n);
            }
            out.flush();
        } catch (IOException | InterruptedException ignored) {
        }
    }

    /**
     * Runs clientCount concurrent HTTP downloads to disk and records aggregate
     * throughput plus p99 client completion latency.
     */
    public HttpBenchmarkResult runFanout(int clientCount, Path outputDir) throws Exception {
        Files.createDirectories(outputDir);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(clientCount);
        long[] clientLatenciesMs = new long[clientCount];

        try (ExecutorService clientPool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < clientCount; i++) {
                final int idx = i;
                clientPool.submit(() -> {
                    try {
                        startGate.await();
                        long t0 = System.nanoTime();
                        downloadOnce(outputDir.resolve("http_client_" + idx + ".bin"));
                        clientLatenciesMs[idx] = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }

            long tStart = System.nanoTime();
            startGate.countDown();
            if (!doneLatch.await(120, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Centralized HTTP baseline timed out");
            }
            long elapsedMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - tStart));

            List<Long> sorted = new ArrayList<>(clientCount);
            for (long v : clientLatenciesMs) {
                sorted.add(v);
            }
            sorted.sort(Long::compareTo);
            int p99Idx = Math.min(clientCount - 1, (int) Math.ceil(clientCount * 0.99) - 1);
            long p99Ms = sorted.get(p99Idx);

            double totalMb = (clientCount * (double) fileLength) / (1024.0 * 1024.0);
            double aggMbps = totalMb / (elapsedMs / 1000.0);
            return new HttpBenchmarkResult(clientCount, fileLength, elapsedMs, aggMbps, p99Ms);
        }
    }

    private void downloadOnce(Path dest) throws IOException {
        try (Socket sock = new Socket(InetAddress.getLoopbackAddress(), port());
             OutputStream reqOut = sock.getOutputStream();
             InputStream rawIn = new BufferedInputStream(sock.getInputStream(), 64 * 1024);
             OutputStream fileOut = Files.newOutputStream(dest)) {

            reqOut.write("GET /payload HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            reqOut.flush();

            //scan past CRLFCRLF header boundary
            int state = 0;
            while (state < 4) {
                int b = rawIn.read();
                if (b < 0) {
                    throw new IOException("EOF inside HTTP headers");
                }
                if ((state == 0 && b == '\r') || (state == 1 && b == '\n')
                        || (state == 2 && b == '\r') || (state == 3 && b == '\n')) {
                    state++;
                } else {
                    state = (b == '\r') ? 1 : 0;
                }
            }

            byte[] buf = new byte[16 * 1024];
            int n;
            while ((n = rawIn.read(buf)) != -1) {
                fileOut.write(buf, 0, n);
            }
        }
    }

    @Override
    public void close() throws IOException {
        running.set(false);
        serverSocket.close();
        pool.shutdownNow();
    }
}
