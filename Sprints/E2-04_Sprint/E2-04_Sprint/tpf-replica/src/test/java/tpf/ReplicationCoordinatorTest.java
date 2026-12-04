package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplicationCoordinatorTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void sealedChunkBecomesDurableAfterThreeReplicaAcks() throws Exception {
        List<String> events = new java.util.concurrent.CopyOnWriteArrayList<>();
        java.util.concurrent.atomic.AtomicReference<ReplicationCoordinator> coordinatorRef =
                new java.util.concurrent.atomic.AtomicReference<>();
        Path sealedDirectory = temporaryDirectory.resolve("selados");
        Path catalogPath = temporaryDirectory.resolve("catalogo.txt");
        Catalog catalog = new Catalog(catalogPath);
        ReplicaRegistry registry = new ReplicaRegistry(events::add);

        try (HubTestSupport fixture = new HubTestSupport(
                temporaryDirectory.resolve("replicas.txt"),
                (id, message) -> coordinatorRef.get().onReplicaMessage(id, message));
             ReplicationCoordinator coordinator = new ReplicationCoordinator(
                     fixture.hub, registry, catalog, sealedDirectory, events::add)) {
            coordinatorRef.set(coordinator);
            List<ReplicaService> replicas = new ArrayList<>();
            try {
                for (int i = 1; i <= Wire.R; i++) {
                    String id = "replica-" + i;
                    ReplicaService replica = new ReplicaService(id, fixture.uri, 1_000_000,
                            fixture.hub.gerarToken(), temporaryDirectory);
                    replicas.add(replica);
                    replica.start();
                }

                awaitCondition(() -> registry.snapshots().size() == Wire.R
                        && registry.snapshots().stream().allMatch(
                        item -> item.state() == ReplicaRegistry.State.VIVA));

                byte[] ciphertext = "sealed-ciphertext".getBytes(StandardCharsets.UTF_8);
                String chunkId = java.util.HexFormat.of().formatHex(
                        MessageDigest.getInstance("SHA-256").digest(ciphertext));
                Files.createDirectories(sealedDirectory);
                Files.write(sealedDirectory.resolve(chunkId + ".bin"), ciphertext);
                Files.writeString(sealedDirectory.resolve(chunkId + ".hdr"),
                        "1;c2FsdA==;bm9uY2U=", StandardCharsets.UTF_8);

                coordinator.chunkSealed(new Catalog.Entry(chunkId, 10, 12,
                        ciphertext.length, List.of(), "SELADO"));
                awaitCondition(() -> catalog.copias(chunkId).size() == Wire.R);

                assertEquals("DURAVEL", catalog.get(chunkId).state());
                assertEquals(Wire.R, catalog.copias(chunkId).size());
                assertTrue(events.stream().anyMatch(event -> event.equals("DURAVEL " + chunkId)));
                assertTrue(registry.snapshots().stream().allMatch(
                        item -> item.reserved() == 0 && item.used() == ciphertext.length));
                assertEquals("DURAVEL", new Catalog(catalogPath).get(chunkId).state());
            } finally {
                replicas.forEach(ReplicaService::close);
            }
        }
    }

    @Test
    void forgedAckIdentityAndHashAreRejected() throws Exception {
        List<String> events = new java.util.concurrent.CopyOnWriteArrayList<>();
        java.util.concurrent.BlockingQueue<String> received =
                new java.util.concurrent.LinkedBlockingQueue<>();
        Path sealedDirectory = temporaryDirectory.resolve("selados");
        Catalog catalog = new Catalog(temporaryDirectory.resolve("catalogo.txt"));
        ReplicaRegistry registry = new ReplicaRegistry();

        try (HubTestSupport fixture = new HubTestSupport(
                temporaryDirectory.resolve("replicas.txt"),
                (id, message) -> received.offer(id + ";" + message));
             ReplicationCoordinator coordinator = new ReplicationCoordinator(
                     fixture.hub, registry, catalog, sealedDirectory, events::add)) {
            HubTestSupport.Authentication replica =
                    fixture.register("replica-one", fixture.hub.gerarToken());
            replica.client().sendAndWait("SUB;tpf-r-replica-one");
            replica.client().sendAndWait("PUB;tpf-lider;HB;replica-one;0;1000000");
            assertEquals("replica-one;HB;replica-one;0;1000000",
                    received.poll(5, TimeUnit.SECONDS));
            registry.onHeartbeat("replica-one", 0, 1_000_000, System.currentTimeMillis());

            byte[] ciphertext = "sealed-ciphertext".getBytes(StandardCharsets.UTF_8);
            String chunkId = java.util.HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(ciphertext));
            Files.createDirectories(sealedDirectory);
            Files.write(sealedDirectory.resolve(chunkId + ".bin"), ciphertext);
            Files.writeString(sealedDirectory.resolve(chunkId + ".hdr"), "header");
            coordinator.chunkSealed(new Catalog.Entry(chunkId, 1, 1,
                    ciphertext.length, List.of(), "SELADO"));
            assertTrue(replica.client().next().startsWith(
                    "PUB;tpf-r-replica-one;STORE;" + chunkId));

            coordinator.onReplicaMessage("replica-one",
                    "ACK;replica-two;" + chunkId + ";" + chunkId);
            coordinator.onReplicaMessage("replica-one",
                    "ACK;replica-one;" + chunkId + ";" + "0".repeat(64));
            assertTrue(catalog.copias(chunkId).isEmpty());
            assertTrue(events.stream().filter(event -> event.startsWith("ACK-REJEITADO"))
                    .count() >= 2);

            coordinator.onReplicaMessage("replica-one",
                    "ACK;replica-one;" + chunkId + ";" + chunkId);
            assertEquals(List.of("replica-one"), catalog.copias(chunkId));
            replica.client().close();
        }
    }

    private static void awaitCondition(java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Timeout à espera do estado de replicação");
    }
}
