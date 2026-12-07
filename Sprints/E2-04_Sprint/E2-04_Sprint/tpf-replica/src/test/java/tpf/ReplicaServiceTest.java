package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplicaServiceTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void replicaPersistsCiphertextBeforeAckAndRejectsQuotaOverflow() throws Exception {
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        Path replicasFile = temporaryDirectory.resolve("replicas.txt");
        try (HubTestSupport fixture = new HubTestSupport(replicasFile,
                (id, message) -> received.offer(id + ";" + message))) {
            long quota = 1_000_000;
            try (ReplicaService replica = new ReplicaService("replica-test", fixture.uri,
                    quota, fixture.hub.gerarToken(), temporaryDirectory)) {
                replica.start();
                awaitMessage(received, "replica-test;INVENTARIO;");

                byte[] ciphertext = "opaque-ciphertext".getBytes(StandardCharsets.UTF_8);
                String chunkId = java.util.HexFormat.of().formatHex(
                        MessageDigest.getInstance("SHA-256").digest(ciphertext));
                byte[] header = "1;c2FsdA==;bm9uY2U=".getBytes(StandardCharsets.UTF_8);
                String store = "STORE;" + chunkId + ";"
                        + Base64.getEncoder().encodeToString(header) + ";"
                        + Base64.getEncoder().encodeToString(ciphertext);

                fixture.hub.publish("tpf-r-replica-test", store);
                awaitMessage(received, "replica-test;ACK;replica-test;" + chunkId + ";" + chunkId);
                Path chunks = temporaryDirectory.resolve("dados-replica-test/chunks");
                assertArrayEquals(ciphertext, Files.readAllBytes(chunks.resolve(chunkId + ".bin")));
                assertArrayEquals(header, Files.readAllBytes(chunks.resolve(chunkId + ".hdr")));
                assertTrue(Files.readString(temporaryDirectory.resolve(
                        "eventos-replica-test.txt")).contains(";STORE;" + chunkId));

                fixture.hub.publish("tpf-r-replica-test", store);
                awaitMessage(received, "replica-test;ACK;replica-test;" + chunkId + ";" + chunkId);
                replica.close();
                awaitFileContains(temporaryDirectory.resolve(
                        "eventos-replica-test.txt"), ";DESLIGADO;shutdown");
            }

            try (ReplicaService smallQuota = new ReplicaService("replica-small", fixture.uri,
                    5, fixture.hub.gerarToken(), temporaryDirectory)) {
                smallQuota.start();
                awaitMessage(received, "replica-small;INVENTARIO;");
                byte[] ciphertext = "opaque-ciphertext".getBytes(StandardCharsets.UTF_8);
                String chunkId = java.util.HexFormat.of().formatHex(
                        MessageDigest.getInstance("SHA-256").digest(ciphertext));
                byte[] header = "1;c2FsdA==;bm9uY2U=".getBytes(StandardCharsets.UTF_8);
                fixture.hub.publish("tpf-r-replica-small", "STORE;" + chunkId + ";"
                        + Base64.getEncoder().encodeToString(header) + ";"
                        + Base64.getEncoder().encodeToString(ciphertext));
                Path events = temporaryDirectory.resolve("eventos-replica-small.txt");
                awaitFileContains(events, ";QUOTA;" + chunkId);
                assertFalse(Files.exists(temporaryDirectory.resolve(
                        "dados-replica-small/chunks/" + chunkId + ".bin")));
                smallQuota.close();
                awaitFileContains(events, ";DESLIGADO;shutdown");
            }
        }
    }

    private static String awaitMessage(BlockingQueue<String> queue, String prefix)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            String message = queue.poll(250, TimeUnit.MILLISECONDS);
            if (message != null && message.startsWith(prefix)) {
                return message;
            }
        }
        throw new AssertionError("Timeout à espera de mensagem com prefixo: " + prefix);
    }

    private static void awaitFileContains(Path path, String content) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            if (Files.exists(path) && Files.readString(path).contains(content)) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Timeout à espera de evento em " + path + ": " + content);
    }
}
