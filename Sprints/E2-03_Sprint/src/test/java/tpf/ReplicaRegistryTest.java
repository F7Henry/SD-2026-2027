package tpf;

import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplicaRegistryTest {
    @Test
    void concurrentReservationsCannotOversubscribeReplicaCapacity() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry();
        registry.onHeartbeat("one", 0, 150_000, 1_000);
        registry.onHeartbeat("two", 0, 150_000, 1_000);
        CountDownLatch start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> {
                start.await();
                return registry.reserveAndChoose("a".repeat(64), 70_000, 1, Set.of()).get(0);
            });
            var second = executor.submit(() -> {
                start.await();
                return registry.reserveAndChoose("b".repeat(64), 70_000, 1, Set.of()).get(0);
            });
            start.countDown();
            Placement.Candidate firstReplica = first.get(5, TimeUnit.SECONDS);
            Placement.Candidate secondReplica = second.get(5, TimeUnit.SECONDS);

            assertNotEquals(firstReplica.id(), secondReplica.id());
            assertTrue(registry.snapshots().stream()
                    .allMatch(replica -> replica.reserved() <= replica.quota()));
            assertTrue(registry.confirmarReserva(firstReplica.id(), "a".repeat(64), 70_000));
            var confirmed = registry.snapshots().stream()
                    .filter(replica -> replica.id().equals(firstReplica.id()))
                    .findFirst().orElseThrow();
            assertEquals(70_000, confirmed.used());
            assertEquals(0, confirmed.reserved());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void heartbeatAgeMovesReplicaThroughAllStates() {
        ReplicaRegistry registry = new ReplicaRegistry();
        registry.onHeartbeat("one", 0, 1_000_000, 20_000);
        assertEquals(ReplicaRegistry.State.VIVA, registry.snapshots().get(0).state());

        registry.atualizarEstados(20_000 + Wire.SUSPEITA_MS);
        assertEquals(ReplicaRegistry.State.SUSPEITA, registry.snapshots().get(0).state());
        registry.atualizarEstados(20_000 + Wire.MORTA_MS);
        assertEquals(ReplicaRegistry.State.MORTA, registry.snapshots().get(0).state());
    }
}
