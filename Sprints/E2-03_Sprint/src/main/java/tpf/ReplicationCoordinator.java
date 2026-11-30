package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Sends STORE operations, validates authenticated ACKs and retries placement
 * rounds until all desired copies exist or MAX_RONDAS is exhausted.
 */
public final class ReplicationCoordinator implements AutoCloseable {
    private final PubSubHub hub;
    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final Path sealedDirectory;
    private final Consumer<String> eventSink;
    private final ScheduledExecutorService scheduler;
    private final Map<String, Progress> progressByChunk = new HashMap<>();
    private final Map<String, Set<String>> sentToByChunk = new HashMap<>();

    public ReplicationCoordinator(PubSubHub hub, ReplicaRegistry registry, Catalog catalog,
                                  Path sealedDirectory, Consumer<String> eventSink) {
        this.hub = hub;
        this.registry = registry;
        this.catalog = catalog;
        this.sealedDirectory = sealedDirectory;
        this.eventSink = eventSink;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "tpf-replication-timeouts");
            thread.setDaemon(true);
            return thread;
        });
    }

    public synchronized void chunkSealed(Catalog.Entry entry) {
        catalog.adicionar(entry);
        Progress progress = new Progress();
        progressByChunk.put(entry.chunkId(), progress);
        sentToByChunk.put(entry.chunkId(), new HashSet<>());
        sendRound(entry.chunkId(), progress);
    }

    public synchronized void onReplicaMessage(String authenticatedId, String message) {
        String[] fields = message.split(";", -1);
        if (fields.length == 0) {
            invalid(authenticatedId, "mensagem vazia");
            return;
        }
        switch (fields[0]) {
            case "HB" -> handleHeartbeat(authenticatedId, fields);
            case "INVENTARIO" -> handleInventory(authenticatedId, fields);
            case "ACK" -> handleAck(authenticatedId, fields);
            default -> invalid(authenticatedId, "tipo de mensagem desconhecido");
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }

    private void handleHeartbeat(String authenticatedId, String[] fields) {
        if (fields.length != 4 || !authenticatedId.equals(fields[1])) {
            invalid(authenticatedId, "HB com id divergente");
            return;
        }
        try {
            registry.onHeartbeat(fields[1], Long.parseLong(fields[2]),
                    Long.parseLong(fields[3]), System.currentTimeMillis());
        } catch (RuntimeException exception) {
            invalid(authenticatedId, "HB inválido");
        }
    }

    private void handleInventory(String authenticatedId, String[] fields) {
        if (fields.length != 3 || !authenticatedId.equals(fields[1])) {
            invalid(authenticatedId, "INVENTARIO com id divergente");
            return;
        }
        eventSink.accept("INVENTARIO " + authenticatedId + " " + fields[2]);
    }

    private void handleAck(String authenticatedId, String[] fields) {
        if (fields.length != 4) {
            reject(null, authenticatedId, "ACK inválido");
            return;
        }
        String replicaId = fields[1];
        String chunkId = fields[2];
        String hash = fields[3];
        Progress progress = progressByChunk.get(chunkId);
        if (!replicaId.equals(authenticatedId)) {
            reject(chunkId, authenticatedId, "id da mensagem difere da ligação");
            return;
        }
        if (!hash.equals(chunkId)) {
            reject(chunkId, authenticatedId, "hash diferente do chunkId");
            return;
        }
        Set<String> sentTo = sentToByChunk.get(chunkId);
        if (sentTo == null || !sentTo.contains(replicaId)) {
            reject(chunkId, authenticatedId, "réplica não recebeu STORE deste chunk");
            return;
        }
        Catalog.Entry entry = catalog.get(chunkId);
        if (entry.replicas().contains(replicaId)) {
            reject(chunkId, authenticatedId, "ACK duplicado");
            return;
        }
        if (entry.replicas().size() >= Wire.R) {
            reject(chunkId, authenticatedId, "número alvo de cópias já atingido");
            return;
        }
        boolean becameDurable = entry.state().equals("SELADO")
                && entry.replicas().size() + 1 >= Math.max(Wire.W_MIN, Wire.R / 2 + 1);
        catalog.confirmar(chunkId, replicaId);
        registry.confirmarReserva(replicaId, chunkId, entry.tamanho());
        if (progress != null) {
            progress.waiting.remove(replicaId);
        }
        eventSink.accept("ACK " + chunkId + " " + replicaId);
        if (becameDurable) {
            eventSink.accept("DURAVEL " + chunkId);
        }
        if (progress != null && catalog.copias(chunkId).size() >= Wire.R) {
            finish(chunkId, progress);
        }
    }

    private void sendRound(String chunkId, Progress progress) {
        Catalog.Entry entry = catalog.get(chunkId);
        if (entry.replicas().size() >= Wire.R || progress.round > Wire.MAX_RONDAS) {
            finish(chunkId, progress);
            return;
        }
        int missing = Wire.R - entry.replicas().size();
        Set<String> exclude = new HashSet<>(progress.requested);
        exclude.addAll(entry.replicas());
        var selected = registry.reserveAndChoose(chunkId, entry.tamanho(), missing, exclude);
        if (progress.round == 1 && selected.size() + entry.replicas().size() < Wire.R) {
            eventSink.accept("SUBREPLICADO " + chunkId + " "
                    + (selected.size() + entry.replicas().size()) + "/" + Wire.R);
        }
        if (progress.round > 1) {
            eventSink.accept("RONDA " + chunkId + " " + progress.round);
        }
        try {
            String header = Base64.getEncoder().encodeToString(
                    Files.readAllBytes(sealedDirectory.resolve(chunkId + ".hdr")));
            String binary = Base64.getEncoder().encodeToString(
                    Files.readAllBytes(sealedDirectory.resolve(chunkId + ".bin")));
            for (Placement.Candidate replica : selected) {
                progress.requested.add(replica.id());
                sentToByChunk.get(chunkId).add(replica.id());
                progress.waiting.put(replica.id(), entry.tamanho());
                eventSink.accept("STORE " + chunkId + " -> " + replica.id());
                try {
                    hub.publish("tpf-r-" + replica.id(),
                            "STORE;" + chunkId + ";" + header + ";" + binary);
                } catch (RuntimeException exception) {
                    eventSink.accept("ERRO STORE " + chunkId + " -> " + replica.id()
                            + ": " + exception.getMessage());
                }
            }
        } catch (IOException exception) {
            selected.forEach(replica ->
                    registry.libertar(replica.id(), chunkId, entry.tamanho()));
            throw new IllegalStateException("Não foi possível ler o chunk selado " + chunkId,
                    exception);
        }
        scheduler.schedule(() -> onTimeout(chunkId), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private synchronized void onTimeout(String chunkId) {
        Progress progress = progressByChunk.get(chunkId);
        if (progress == null) {
            return;
        }
        for (String id : Set.copyOf(progress.waiting.keySet())) {
            registry.libertar(id, chunkId, progress.waiting.remove(id));
        }
        if (catalog.copias(chunkId).size() >= Wire.R || progress.round >= Wire.MAX_RONDAS) {
            finish(chunkId, progress);
            return;
        }
        progress.round++;
        sendRound(chunkId, progress);
    }

    private void finish(String chunkId, Progress progress) {
        for (Map.Entry<String, Long> waiting : progress.waiting.entrySet()) {
            registry.libertar(waiting.getKey(), chunkId, waiting.getValue());
        }
        progress.waiting.clear();
        progressByChunk.remove(chunkId, progress);
    }

    private void reject(String chunkId, String id, String reason) {
        eventSink.accept("ACK-REJEITADO " + (chunkId == null ? "desconhecido" : chunkId)
                + " " + id + " " + reason);
    }

    private void invalid(String id, String reason) {
        eventSink.accept("ERRO " + id + " " + reason);
    }

    private static final class Progress {
        private final Set<String> requested = new HashSet<>();
        private final Map<String, Long> waiting = new HashMap<>();
        private int round = 1;

    }

}
