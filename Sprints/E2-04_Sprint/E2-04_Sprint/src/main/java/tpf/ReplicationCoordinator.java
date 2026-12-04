package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Envia STORE, valida ACK autenticados e repete rondas de colocação até haver R
 * cópias ou se esgotar MAX_RONDAS (E2-03). No E2-04 serve também as reparações
 * do {@link Reconciler}: o STORE de reparação é enviado aqui e o ACK é validado
 * pelo mesmo {@link #handleAck}.
 *
 * <p>Todos os métodos públicos são {@code synchronized} no próprio coordenador.
 * O reconciliador planeia as suas ações dentro de {@link #atomicamente}, ou seja,
 * com o mesmo monitor: nunca vê o catálogo e o registo a meio do processamento
 * de um ACK (catalog.confirmar + registry.confirmarReserva + fim do progresso).</p>
 */
public final class ReplicationCoordinator implements AutoCloseable {
    private final Publicador hub;
    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final Path sealedDirectory;
    private final Consumer<String> eventSink;
    private final ScheduledExecutorService scheduler;
    private final Map<String, Progress> progressByChunk = new HashMap<>();
    private final Map<String, Set<String>> sentToByChunk = new HashMap<>();

    public ReplicationCoordinator(Publicador hub, ReplicaRegistry registry, Catalog catalog,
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
        Progress progress = new Progress(false);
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
            case "INVENTARIO" -> handleInventory(authenticatedId, message);
            case "ACK" -> handleAck(authenticatedId, fields);
            default -> invalid(authenticatedId, "tipo de mensagem desconhecido");
        }
    }

    // ------------------------------------------------------------------
    // E2-04: serviço ao reconciliador
    // ------------------------------------------------------------------

    /** Executa {@code acao} com o monitor do coordenador (exclusão mútua com os ACK). */
    public synchronized <T> T atomicamente(Supplier<T> acao) {
        return acao.get();
    }

    /** true se há colocação inicial ou reparação deste chunk à espera de ACK. */
    public synchronized boolean emCurso(String chunkId) {
        return progressByChunk.containsKey(chunkId);
    }

    /** Réplicas com STORE deste chunk enviado e ACK ainda por chegar. */
    public synchronized Set<String> pendentes(String chunkId) {
        Progress progress = progressByChunk.get(chunkId);
        return progress == null ? Set.of() : Set.copyOf(progress.waiting.keySet());
    }

    public synchronized long reparacoesEmCurso() {
        return progressByChunk.values().stream().filter(progress -> progress.reparacao).count();
    }

    /**
     * Envia o STORE de reparação às réplicas escolhidas (já com espaço reservado
     * por reserveAndChoose). O ACK é tratado por {@link #handleAck}. Ao fim de
     * ACK_TIMEOUT_MS as reservas pendentes são libertadas; uma nova tentativa fica
     * para a ronda seguinte do reconciliador.
     */
    public synchronized void enviarReparacao(String chunkId, List<Placement.Candidate> destinos,
                                             byte[] header, byte[] binary, String origem) {
        if (!catalog.contem(chunkId) || destinos.isEmpty()) {
            destinos.forEach(destino ->
                    registry.libertar(destino.id(), chunkId, binary.length));
            return;
        }
        long tamanho = catalog.get(chunkId).tamanho();
        Progress progress = progressByChunk.computeIfAbsent(chunkId,
                ignored -> new Progress(true));
        sentToByChunk.computeIfAbsent(chunkId, ignored -> new HashSet<>());
        String store = "STORE;" + chunkId + ";" + Base64.getEncoder().encodeToString(header)
                + ";" + Base64.getEncoder().encodeToString(binary);
        for (Placement.Candidate destino : destinos) {
            progress.requested.add(destino.id());
            progress.waiting.put(destino.id(), tamanho);
            sentToByChunk.get(chunkId).add(destino.id());
            eventSink.accept("REPARACAO;" + chunkId + ";" + origem + ";" + destino.id());
            eventSink.accept("STORE " + chunkId + " -> " + destino.id());
            publicar("tpf-r-" + destino.id(), store, chunkId, destino.id());
        }
        scheduler.schedule(() -> onTimeout(chunkId), Wire.ACK_TIMEOUT_MS,
                TimeUnit.MILLISECONDS);
    }

    /**
     * Uma réplica mostrou (INVENTARIO) que tem um chunk conhecido que não estava
     * registado como cópia. Acrescenta-o pelo mesmo caminho de um ACK válido.
     */
    public synchronized boolean adicionarCopia(String chunkId, String replicaId) {
        if (!catalog.contem(chunkId)) {
            return false;
        }
        Catalog.Entry entry = catalog.get(chunkId);
        if (entry.replicas().contains(replicaId)) {
            return false;
        }
        boolean becameDurable = entry.state().equals("SELADO")
                && entry.replicas().size() + 1 >= Wire.ackNecessarios();
        catalog.confirmar(chunkId, replicaId);
        registry.confirmarReserva(replicaId, chunkId, entry.tamanho());
        Progress progress = progressByChunk.get(chunkId);
        if (progress != null) {
            Long reservado = progress.waiting.remove(replicaId);
            if (reservado != null) {
                registry.libertar(replicaId, chunkId, reservado);
            }
        }
        if (becameDurable) {
            eventSink.accept("DURAVEL " + chunkId);
        }
        return true;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }

    // ------------------------------------------------------------------
    // E2-03
    // ------------------------------------------------------------------

    private void handleHeartbeat(String authenticatedId, String[] fields) {
        if ((fields.length != 4 && fields.length != 5) || !authenticatedId.equals(fields[1])) {
            invalid(authenticatedId, "HB com id divergente");
            return;
        }
        try {
            long versao = fields.length == 5 ? Long.parseLong(fields[4]) : -1;
            registry.onHeartbeat(fields[1], Long.parseLong(fields[2]),
                    Long.parseLong(fields[3]), versao, System.currentTimeMillis());
        } catch (RuntimeException exception) {
            invalid(authenticatedId, "HB inválido");
        }
    }

    private void handleInventory(String authenticatedId, String message) {
        try {
            Wire.Inventario inventario = Wire.Inventario.decode(message);
            if (!authenticatedId.equals(inventario.replica())) {
                invalid(authenticatedId, "INVENTARIO com id divergente");
                return;
            }
            eventSink.accept("INVENTARIO " + authenticatedId + " "
                    + inventario.chunkIds().size());
        } catch (IllegalArgumentException exception) {
            invalid(authenticatedId, "INVENTARIO inválido");
        }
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
        if (!catalog.contem(chunkId)) {
            reject(chunkId, authenticatedId, "chunk fora do catálogo");
            return;
        }
        Catalog.Entry entry = catalog.get(chunkId);
        if (entry.replicas().contains(replicaId)) {
            reject(chunkId, authenticatedId, "ACK duplicado");
            return;
        }
        // Mesmo critério do reconciliador: só contam cópias em réplicas não MORTA.
        if (entry.replicas().stream().filter(registry::contaComoCopia).count() >= Wire.r()) {
            reject(chunkId, authenticatedId, "número alvo de cópias já atingido");
            if (progress != null) {
                Long reservado = progress.waiting.remove(replicaId);
                if (reservado != null) {
                    registry.libertar(replicaId, chunkId, reservado);
                }
            }
            return;
        }
        boolean becameDurable = entry.state().equals("SELADO")
                && entry.replicas().size() + 1 >= Wire.ackNecessarios();
        catalog.confirmar(chunkId, replicaId);
        registry.confirmarReserva(replicaId, chunkId, entry.tamanho());
        if (progress != null) {
            progress.waiting.remove(replicaId);
        }
        eventSink.accept("ACK " + chunkId + " " + replicaId);
        if (becameDurable) {
            eventSink.accept("DURAVEL " + chunkId);
        }
        if (progress != null && (catalog.copias(chunkId).size() >= Wire.r()
                || (progress.reparacao && progress.waiting.isEmpty()))) {
            finish(chunkId, progress);
        }
    }

    private void sendRound(String chunkId, Progress progress) {
        Catalog.Entry entry = catalog.get(chunkId);
        int r = Wire.r();
        if (entry.replicas().size() >= r || progress.round > Wire.MAX_RONDAS) {
            finish(chunkId, progress);
            return;
        }
        int missing = r - entry.replicas().size();
        Set<String> exclude = new HashSet<>(progress.requested);
        exclude.addAll(entry.replicas());
        var selected = registry.reserveAndChoose(chunkId, entry.tamanho(), missing, exclude);
        if (progress.round == 1 && selected.size() + entry.replicas().size() < r) {
            eventSink.accept("SUBREPLICADO " + chunkId + " "
                    + (selected.size() + entry.replicas().size()) + "/" + r);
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
                publicar("tpf-r-" + replica.id(),
                        "STORE;" + chunkId + ";" + header + ";" + binary, chunkId, replica.id());
            }
        } catch (IOException exception) {
            selected.forEach(replica ->
                    registry.libertar(replica.id(), chunkId, entry.tamanho()));
            finish(chunkId, progress);
            eventSink.accept("ERRO não foi possível ler o chunk selado " + chunkId);
            return;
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
        if (progress.reparacao || !catalog.contem(chunkId)
                || catalog.copias(chunkId).size() >= Wire.r()
                || progress.round >= Wire.MAX_RONDAS) {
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

    private void publicar(String topico, String mensagem, String chunkId, String replica) {
        try {
            hub.publish(topico, mensagem);
        } catch (RuntimeException exception) {
            eventSink.accept("ERRO STORE " + chunkId + " -> " + replica + ": "
                    + exception.getMessage());
        }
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
        private final boolean reparacao;
        private int round = 1;

        private Progress(boolean reparacao) {
            this.reparacao = reparacao;
        }
    }
}
