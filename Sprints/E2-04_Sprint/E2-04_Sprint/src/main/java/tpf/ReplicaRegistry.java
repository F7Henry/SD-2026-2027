package tpf;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Thread-safe replica liveness, capacity, and placement reservation registry.
 */
public final class ReplicaRegistry {
    private final Map<String, Replica> replicas = new HashMap<>();
    private final Consumer<String> eventSink;

    public ReplicaRegistry(Consumer<String> eventSink) {
        this.eventSink = Objects.requireNonNull(eventSink, "eventSink");
    }

    public ReplicaRegistry() {
        this(ignored -> { });
    }

    public synchronized void register(String id) {
        requireId(id);
        replicas.computeIfAbsent(id, Replica::new);
    }

    public synchronized boolean remove(String id) {
        return replicas.remove(id) != null;
    }

    public synchronized void onHeartbeat(String id, long used, long quota, long nowMillis) {
        onHeartbeat(id, used, quota, -1, nowMillis);
    }

    /** HB do E2-04: inclui a versão do manifesto guardada pela réplica (-1 = não indicada). */
    public synchronized void onHeartbeat(String id, long used, long quota, long versaoManifesto,
                                         long nowMillis) {
        requireId(id);
        if (used < 0 || quota <= 0 || used > quota) {
            throw new IllegalArgumentException("Ocupação/quota inválida no heartbeat de " + id);
        }
        Replica replica = replicas.computeIfAbsent(id, Replica::new);
        State old = replica.state;
        replica.used = used;
        replica.quota = quota;
        replica.lastHeartbeat = nowMillis;
        if (versaoManifesto >= 0) {
            replica.versaoManifesto = versaoManifesto;
        }
        replica.state = State.VIVA;
        transition(replica, old, replica.state);
    }

    public synchronized void atualizarEstados(long nowMillis) {
        for (Replica replica : replicas.values()) {
            long elapsed = Math.max(0, nowMillis - replica.lastHeartbeat);
            State next = elapsed >= Wire.MORTA_MS ? State.MORTA
                    : elapsed >= Wire.SUSPEITA_MS ? State.SUSPEITA : replica.state;
            State old = replica.state;
            replica.state = next;
            transition(replica, old, next);
        }
    }

    public synchronized List<ReplicaSnapshot> snapshots() {
        return replicas.values().stream()
                .map(Replica::snapshot)
                .sorted(Comparator.comparing(ReplicaSnapshot::id))
                .toList();
    }

    public synchronized List<Placement.Candidate> reserveAndChoose(
            String chunkId, long size, int count, Set<String> exclude) {
        Objects.requireNonNull(exclude, "exclude");
        List<Placement.Candidate> candidates = replicas.values().stream()
                .filter(replica -> replica.state != State.MORTA)
                .map(replica -> new Placement.Candidate(replica.id, replica.free()))
                .toList();
        List<Placement.Candidate> selected =
                Placement.choose(chunkId, size, count, candidates, exclude);
        if (Wire.falha(1)) {
            // Falha 1 (injetada): escolhe sem reservar espaço.
            return List.copyOf(selected);
        }
        for (Placement.Candidate candidate : selected) {
            Replica replica = replicas.get(candidate.id());
            replica.reserved = Math.addExact(replica.reserved, size);
            replica.reservations.merge(chunkId, size, Math::addExact);
        }
        return List.copyOf(selected);
    }

    public synchronized boolean confirmarReserva(String id, String chunkId, long size) {
        Replica replica = replicas.get(id);
        if (replica == null || size < 0 || replica.confirmedChunks.contains(chunkId)) {
            return false;
        }
        long updatedUsed = Math.addExact(replica.used, size);
        Long reservation = replica.reservations.remove(chunkId);
        if (reservation != null) {
            replica.reserved -= reservation;
        }
        replica.used = updatedUsed;
        replica.confirmedChunks.add(chunkId);
        return true;
    }

    public synchronized boolean libertar(String id, String chunkId, long size) {
        Replica replica = replicas.get(id);
        if (replica == null || size < 0) {
            return false;
        }
        Long reservation = replica.reservations.remove(chunkId);
        if (reservation == null) {
            return false;
        }
        replica.reserved -= reservation;
        return true;
    }

    /**
     * Uma cópia deixou de existir (DELETE, POSSE_FALHOU, ...): desconta os bytes
     * de usados até ao HB seguinte e permite voltar a confirmar o mesmo chunk.
     */
    public synchronized void removerCopia(String id, String chunkId, long size) {
        Replica replica = replicas.get(id);
        if (replica == null) {
            return;
        }
        if (replica.confirmedChunks.remove(chunkId)) {
            replica.used = Math.max(0, replica.used - size);
        }
    }

    /** Estado atual, ou null se a réplica não estiver registada. */
    public synchronized State estado(String id) {
        Replica replica = replicas.get(id);
        return replica == null ? null : replica.state;
    }

    /** true se a réplica está registada e não está MORTA (VIVA ou SUSPEITA). */
    public synchronized boolean naoMorta(String id) {
        Replica replica = replicas.get(id);
        return replica != null && replica.state != State.MORTA;
    }

    /**
     * Critério único para "esta cópia conta para R": réplica não MORTA (VIVA ou
     * SUSPEITA). Com a Falha 4 injetada, só VIVA.
     */
    public synchronized boolean contaComoCopia(String id) {
        return Wire.falha(4) ? viva(id) : naoMorta(id);
    }

    public synchronized boolean viva(String id) {
        Replica replica = replicas.get(id);
        return replica != null && replica.state == State.VIVA;
    }

    /** true se já chegou pelo menos um HB desta réplica desde o arranque do líder. */
    public synchronized boolean jaVista(String id) {
        Replica replica = replicas.get(id);
        return replica != null && replica.lastHeartbeat > 0;
    }

    public synchronized long livre(String id) {
        Replica replica = replicas.get(id);
        return replica == null ? 0 : replica.free();
    }

    private void transition(Replica replica, State old, State next) {
        if (old != next) {
            eventSink.accept("ESTADO " + replica.id + " " + old + " -> " + next);
        }
    }

    private static void requireId(String id) {
        if (id == null || !id.matches("[A-Za-z0-9._-]{1,64}")) {
            throw new IllegalArgumentException("Identificador de réplica inválido");
        }
    }

    public enum State {
        VIVA, SUSPEITA, MORTA
    }

    public record ReplicaSnapshot(String id, State state, long quota, long used,
                                  long reserved, long lastHeartbeat, long freeBytes,
                                  long versaoManifesto) {
    }

    private static final class Replica {
        private final String id;
        private State state = State.MORTA;
        private long quota;
        private long used;
        private long reserved;
        private long lastHeartbeat;
        private long versaoManifesto;
        private final Map<String, Long> reservations = new HashMap<>();
        private final Set<String> confirmedChunks = new HashSet<>();

        private Replica(String id) {
            this.id = id;
        }

        private long free() {
            return Math.max(0, quota - used - reserved);
        }

        private ReplicaSnapshot snapshot() {
            return new ReplicaSnapshot(id, state, quota, used, reserved,
                    lastHeartbeat, free(), versaoManifesto);
        }
    }
}
