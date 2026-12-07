package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Reconciliador periódico do líder. Cada {@link #ronda()} corre de
 * RECONCILIACAO_MS em RECONCILIACAO_MS na sua própria thread e faz, por esta
 * ordem: reparação de subreplicados, remoção do excesso, um desafio de posse e
 * a publicação do manifesto.
 *
 * <p>Concorrência: a decisão (ler catálogo + registo, reservar destinos, retirar
 * cópias) é tomada dentro de {@link ReplicationCoordinator#atomicamente}, com o
 * mesmo monitor que processa os ACK. A parte lenta (FETCH, espera por POSSE) é
 * assíncrona e as continuações correm na thread do reconciliador, por isso uma
 * ronda nunca bloqueia o hub nem os ACK.</p>
 */
public final class Reconciler implements AutoCloseable {
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final ReplicationCoordinator coordinator;
    private final Publicador hub;
    private final Pedidos pedidos;
    private final HeartbeatMonitor monitor;
    private final Desafios desafios;
    private final VersaoManifesto versao;
    private final Path selados;
    private final byte[] masterKey;
    private final Consumer<String> eventos;
    private final ScheduledExecutorService executor;
    private final SecureRandom random = new SecureRandom();

    private volatile boolean ativo;
    private final Map<String, List<String>> inventariosEmEspera = new LinkedHashMap<>();
    /** Chunks cuja reparação espera por um FETCH (só tocado na thread do reconciliador). */
    private final Set<String> fetchEmCurso = ConcurrentHashMap.newKeySet();
    private final Set<String> subreplicadosConhecidos = new HashSet<>();
    private long modificacoesPublicadas = -1;
    private long ultimaPublicacaoMs;
    private volatile Wire.Manifesto ultimoManifesto;

    public Reconciler(Catalog catalog, ReplicaRegistry registry,
                      ReplicationCoordinator coordinator, Publicador hub, Pedidos pedidos,
                      HeartbeatMonitor monitor, Desafios desafios, VersaoManifesto versao,
                      Path selados, byte[] masterKey, Consumer<String> eventos) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.hub = Objects.requireNonNull(hub, "hub");
        this.pedidos = Objects.requireNonNull(pedidos, "pedidos");
        this.monitor = monitor;
        this.desafios = Objects.requireNonNull(desafios, "desafios");
        this.versao = Objects.requireNonNull(versao, "versao");
        this.selados = Objects.requireNonNull(selados, "selados");
        this.masterKey = masterKey.clone();
        this.eventos = Objects.requireNonNull(eventos, "eventos");
        this.executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "tpf-reconciliador");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Começa a reconciliar. Antes disto (arranque e recuperação total) os
     * INVENTARIO recebidos ficam guardados e nada é apagado: com o catálogo ainda
     * vazio, todos os chunks pareceriam desconhecidos.
     */
    public void ativar() {
        Map<String, List<String>> guardados;
        synchronized (inventariosEmEspera) {
            ativo = true;
            guardados = new LinkedHashMap<>(inventariosEmEspera);
            inventariosEmEspera.clear();
        }
        guardados.forEach((id, ids) -> aplicarInventario(id, ids, true));
        executor.scheduleWithFixedDelay(this::rondaSegura, Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    public boolean ativo() {
        return ativo;
    }

    /** Inventários recebidos antes de {@link #ativar()} (usados pela recuperação total). */
    public Map<String, List<String>> inventariosEmEspera() {
        synchronized (inventariosEmEspera) {
            return Map.copyOf(inventariosEmEspera);
        }
    }

    /** Executa uma ronda já, na thread do reconciliador, e espera que termine. */
    public void rondaAgora() {
        try {
            executor.submit(this::rondaSegura).get();
        } catch (Exception exception) {
            throw new IllegalStateException("Ronda falhou", exception);
        }
    }

    private void rondaSegura() {
        try {
            ronda();
        } catch (RuntimeException exception) {
            eventos.accept("ERRO reconciliador: " + exception);
        }
    }

    void ronda() {
        if (!ativo) {
            return;
        }
        registry.atualizarEstados(System.currentTimeMillis());
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifesto();
    }

    // ------------------------------------------------------------------
    // 1. Reparação
    // ------------------------------------------------------------------

    /** Que cópias contam: VIVA e SUSPEITA; com a Falha 4, só VIVA. */
    private Predicate<String> contam() {
        return registry::contaComoCopia;
    }

    private record Plano(Catalog.Entry entrada, List<Placement.Candidate> destinos,
                         List<String> fontes) {
    }

    void repararSubreplicados() {
        int r = Wire.r();
        Predicate<String> conta = contam();
        List<Plano> planos = coordinator.atomicamente(() -> {
            PriorityQueue<Catalog.Entry> fila = new PriorityQueue<>(Comparator
                    .comparingLong((Catalog.Entry e) -> e.replicas().stream().filter(conta).count())
                    .thenComparingLong(Catalog.Entry::lsnDe));
            Set<String> agora = new HashSet<>();
            for (Catalog.Entry entrada : catalog.entradas()) {
                long n = entrada.replicas().stream().filter(conta).count();
                if (n >= r) {
                    continue;
                }
                agora.add(entrada.chunkId());
                if (subreplicadosConhecidos.add(entrada.chunkId())) {
                    eventos.accept("SUBREPLICADO;" + entrada.chunkId() + ";" + n + "/" + r);
                }
                if (!coordinator.emCurso(entrada.chunkId())
                        && !fetchEmCurso.contains(entrada.chunkId())) {
                    fila.add(entrada);
                }
            }
            subreplicadosConhecidos.retainAll(agora);

            List<Plano> resultado = new ArrayList<>();
            while (!fila.isEmpty() && resultado.size() < Wire.REPARACOES_POR_RONDA) {
                Catalog.Entry entrada = fila.poll();
                // As cópias em réplicas MORTA (ou removidas) saem do catálogo. Se a
                // réplica regressar, o INVENTARIO volta a acrescentá-las.
                for (String id : entrada.replicas()) {
                    if (registry.estado(id) == null
                            || registry.estado(id) == ReplicaRegistry.State.MORTA) {
                        catalog.removerReplica(entrada.chunkId(), id);
                        eventos.accept("COPIA-PERDIDA;" + entrada.chunkId() + ";" + id);
                    }
                }
                Catalog.Entry atual = catalog.get(entrada.chunkId());
                List<String> validas = atual.replicas().stream().filter(conta).toList();
                int faltam = r - validas.size();
                if (faltam <= 0) {
                    continue;
                }
                Set<String> exclude = new HashSet<>(atual.replicas());
                exclude.addAll(coordinator.pendentes(atual.chunkId()));
                List<Placement.Candidate> destinos = registry.reserveAndChoose(
                        atual.chunkId(), atual.tamanho(), faltam, exclude);
                if (destinos.isEmpty()) {
                    continue;
                }
                List<String> fontes = validas.stream().filter(registry::viva).toList();
                resultado.add(new Plano(atual, destinos,
                        monitor == null ? fontes : monitor.ordenar(fontes)));
            }
            return resultado;
        });

        for (Plano plano : planos) {
            String chunkId = plano.entrada().chunkId();
            Path bin = selados.resolve(chunkId + ".bin");
            Path hdr = selados.resolve(chunkId + ".hdr");
            if (Files.exists(bin) && Files.exists(hdr)) {
                try {
                    coordinator.enviarReparacao(chunkId, plano.destinos(),
                            Files.readAllBytes(hdr), Files.readAllBytes(bin), "lider");
                    continue;
                } catch (IOException exception) {
                    eventos.accept("ERRO selados/" + chunkId + " ilegível, a usar FETCH");
                }
            }
            fetchEmCurso.add(chunkId);
            buscarEReparar(plano, 0);
        }
    }

    /**
     * Pede o chunk à fonte {@code indice} (FETCH) e, se os bytes forem válidos,
     * envia o STORE de reparação. Os bytes são verificados antes de reenviar:
     * primeiro o hash (chunkId = SHA-256 do texto cifrado), depois a tag GCM, que
     * autentica também o salt, o nonce e a versão de chave do cabeçalho.
     */
    private void buscarEReparar(Plano plano, int indice) {
        String chunkId = plano.entrada().chunkId();
        if (indice >= plano.fontes().size()) {
            plano.destinos().forEach(destino ->
                    registry.libertar(destino.id(), chunkId, plano.entrada().tamanho()));
            fetchEmCurso.remove(chunkId);
            eventos.accept("ERRO reparação de " + chunkId + " sem fonte válida");
            return;
        }
        String fonte = plano.fontes().get(indice);
        String pedido = pedidos.novo();
        long inicio = System.currentTimeMillis();
        CompletableFuture<Wire.Data> resposta = pedidos.esperar(pedido, fonte, Wire.Data.class,
                Wire.ACK_TIMEOUT_MS);
        hub.publish("tpf-r-" + fonte, new Wire.Fetch(pedido, chunkId).encode());
        resposta.whenCompleteAsync((data, falha) -> {
            if (falha != null) {
                buscarEReparar(plano, indice + 1);
                return;
            }
            if (monitor != null) {
                monitor.registarResposta(fonte, System.currentTimeMillis() - inicio);
            }
            if (!valido(chunkId, data)) {
                eventos.accept("INTEGRIDADE;" + chunkId + ";" + fonte);
                tratarCopiaInvalida(chunkId, fonte);
                buscarEReparar(plano, indice + 1);
                return;
            }
            byte[] cabecalho = Sealed.cabecalho(data.versaoChave(), data.salt(), data.nonce())
                    .getBytes(StandardCharsets.UTF_8);
            fetchEmCurso.remove(chunkId);
            coordinator.enviarReparacao(chunkId, plano.destinos(), cabecalho, data.dados(), fonte);
        }, executor);
    }

    private boolean valido(String chunkId, Wire.Data data) {
        if (!data.chunkId().equals(chunkId) || !Wire.sha256Hex(data.dados()).equals(chunkId)) {
            return false;
        }
        try {
            ChunkCrypto.open(masterKey, data.selado());
            return true;
        } catch (IllegalArgumentException exception) {
            return false;
        }
    }

    /**
     * Retira uma cópia que se provou inválida (POSSE_FALHOU, INTEGRIDADE) e pede
     * à réplica que a apague. A reparação acontece na ronda seguinte.
     */
    public void tratarCopiaInvalida(String chunkId, String replica) {
        boolean removida = coordinator.atomicamente(() -> {
            if (!catalog.contem(chunkId)) {
                return false;
            }
            long tamanho = catalog.get(chunkId).tamanho();
            boolean ok = catalog.removerReplica(chunkId, replica);
            registry.removerCopia(replica, chunkId, tamanho);
            return ok;
        });
        hub.publish("tpf-r-" + replica, new Wire.Delete(chunkId).encode());
        if (removida) {
            eventos.accept("COPIA-INVALIDA;" + chunkId + ";" + replica);
        }
    }

    // ------------------------------------------------------------------
    // 2. Excesso
    // ------------------------------------------------------------------

    void removerExcesso() {
        int r = Wire.r();
        Predicate<String> conta = contam();
        coordinator.atomicamente(() -> {
            for (Catalog.Entry entrada : catalog.entradas()) {
                if (coordinator.emCurso(entrada.chunkId())) {
                    continue;
                }
                List<String> validas = entrada.replicas().stream().filter(conta).toList();
                if (validas.size() <= r) {
                    continue;
                }
                eventos.accept("EXCESSO;" + entrada.chunkId() + ";" + validas.size() + "/" + r);
                List<String> ordem = validas.stream()
                        .sorted(Comparator.comparingLong(registry::livre)
                                .thenComparing(Comparator.naturalOrder()))
                        .toList();
                for (String id : ordem.subList(0, validas.size() - r)) {
                    hub.publish("tpf-r-" + id, new Wire.Delete(entrada.chunkId()).encode());
                    catalog.removerReplica(entrada.chunkId(), id);
                    registry.removerCopia(id, entrada.chunkId(), entrada.tamanho());
                    eventos.accept("REMOVIDO;" + entrada.chunkId() + ";" + id);
                }
            }
            return null;
        });
    }

    // ------------------------------------------------------------------
    // 3. Prova de posse
    // ------------------------------------------------------------------

    void desafiarPosse() {
        Set<String> comDesafios = desafios.chunksComDesafios();
        List<Catalog.Entry> candidatos = catalog.entradas().stream()
                .filter(e -> comDesafios.contains(e.chunkId()))
                .filter(e -> e.replicas().stream().anyMatch(registry::viva))
                .toList();
        if (candidatos.isEmpty()) {
            return;
        }
        Catalog.Entry entrada = candidatos.get(random.nextInt(candidatos.size()));
        List<String> vivas = entrada.replicas().stream().filter(registry::viva).toList();
        String replica = vivas.get(random.nextInt(vivas.size()));
        Desafios.Desafio desafio = desafios.consumir(entrada.chunkId()).orElse(null);
        if (desafio == null) {
            return;
        }
        String pedido = pedidos.novo();
        long inicio = System.currentTimeMillis();
        CompletableFuture<Wire.Posse> resposta = pedidos.esperar(pedido, replica,
                Wire.Posse.class, Wire.ACK_TIMEOUT_MS);
        hub.publish("tpf-r-" + replica, new Wire.PosseDesafio(pedido, entrada.chunkId(),
                desafio.inicio(), desafio.comprimento(), desafio.nonce()).encode());
        resposta.whenCompleteAsync((posse, falha) -> {
            if (falha != null && !registry.viva(replica)) {
                // Sem resposta, mas a réplica também deixou de enviar HB (ex.: kill -STOP):
                // é um problema de vivacidade, tratado pelos heartbeats (SUSPEITA não
                // provoca reparações; MORTA sim). Não é prova de que perdeu os bytes.
                eventos.accept("POSSE_INCONCLUSIVO;" + entrada.chunkId() + ";" + replica
                        + ";" + registry.estado(replica));
            } else if (falha != null) {
                eventos.accept("POSSE_FALHOU;" + entrada.chunkId() + ";" + replica
                        + ";sem resposta");
                tratarCopiaInvalida(entrada.chunkId(), replica);
            } else if (!posse.hash().equals(desafio.esperado())) {
                eventos.accept("POSSE_FALHOU;" + entrada.chunkId() + ";" + replica
                        + ";hash errado");
                tratarCopiaInvalida(entrada.chunkId(), replica);
            } else {
                if (monitor != null) {
                    monitor.registarResposta(replica, System.currentTimeMillis() - inicio);
                }
                eventos.accept("POSSE_OK;" + entrada.chunkId() + ";" + replica);
            }
        }, executor);
    }

    // ------------------------------------------------------------------
    // 4. Manifesto
    // ------------------------------------------------------------------

    void publicarManifesto() {
        List<ReplicaRegistry.ReplicaSnapshot> vivas = registry.snapshots().stream()
                .filter(s -> s.state() == ReplicaRegistry.State.VIVA).toList();
        if (vivas.isEmpty()) {
            return;
        }
        long agora = System.currentTimeMillis();
        long modificacoes = catalog.modificacoes();
        if (ultimoManifesto == null || modificacoes != modificacoesPublicadas
                || agora - ultimaPublicacaoMs >= Wire.MANIFESTO_MS) {
            long v = versao.proxima();
            byte[] texto = catalog.paraManifesto(v);
            Wire.Manifesto manifesto = Wire.Manifesto.de(v, ChunkCrypto.seal(masterKey, texto));
            String mensagem = manifesto.encode();
            for (ReplicaRegistry.ReplicaSnapshot replica : vivas) {
                hub.publish("tpf-r-" + replica.id(), mensagem);
            }
            ultimoManifesto = manifesto;
            modificacoesPublicadas = modificacoes;
            ultimaPublicacaoMs = agora;
            eventos.accept("MANIFESTO;" + v);
            return;
        }
        // Réplicas que regressaram e anunciam no HB uma versão anterior.
        String mensagem = null;
        for (ReplicaRegistry.ReplicaSnapshot replica : vivas) {
            if (replica.versaoManifesto() < ultimoManifesto.versao()) {
                mensagem = mensagem == null ? ultimoManifesto.encode() : mensagem;
                hub.publish("tpf-r-" + replica.id(), mensagem);
            }
        }
    }

    public long versaoPublicada() {
        Wire.Manifesto atual = ultimoManifesto;
        return atual == null ? 0 : atual.versao();
    }

    public long reparacoesEmCurso() {
        return coordinator.reparacoesEmCurso() + fetchEmCurso.size();
    }

    // ------------------------------------------------------------------
    // Inventário
    // ------------------------------------------------------------------

    /**
     * Chamado em cada INVENTARIO, na thread do hub. É síncrono de propósito: as
     * mensagens de uma ligação chegam por ordem, por isso o inventário é comparado
     * com o catálogo tal como estava quando a réplica o enviou (os ACK anteriores
     * já foram aplicados, os seguintes ainda não).
     */
    public void onInventario(String replica, List<String> chunkIds) {
        boolean regresso = registry.estado(replica) == ReplicaRegistry.State.MORTA
                && registry.jaVista(replica);
        synchronized (inventariosEmEspera) {
            if (!ativo) {
                inventariosEmEspera.put(replica, List.copyOf(chunkIds));
                return;
            }
        }
        if (regresso) {
            eventos.accept("REGRESSO;" + replica);
        }
        aplicarInventario(replica, chunkIds, true);
    }

    /**
     * Compara o inventário de uma réplica com o catálogo: acrescenta cópias de
     * chunks conhecidos que não estavam registadas, retira as que a réplica já não
     * tem e devolve os chunks desconhecidos (apagando-os se {@code apagar}).
     */
    public Set<String> aplicarInventario(String replica, List<String> chunkIds, boolean apagar) {
        Set<String> tem = new HashSet<>(chunkIds);
        Set<String> desconhecidos = coordinator.atomicamente(() -> {
            Set<String> fora = new HashSet<>();
            for (String chunkId : chunkIds) {
                if (!catalog.contem(chunkId)) {
                    fora.add(chunkId);
                } else if (coordinator.adicionarCopia(chunkId, replica)) {
                    eventos.accept("COPIA-INVENTARIO;" + chunkId + ";" + replica);
                }
            }
            for (Catalog.Entry entrada : catalog.entradas()) {
                if (entrada.replicas().contains(replica) && !tem.contains(entrada.chunkId())) {
                    catalog.removerReplica(entrada.chunkId(), replica);
                    registry.removerCopia(replica, entrada.chunkId(), entrada.tamanho());
                    eventos.accept("INVENTARIO-FALTA;" + entrada.chunkId() + ";" + replica);
                }
            }
            return fora;
        });
        if (apagar) {
            for (String chunkId : desconhecidos) {
                hub.publish("tpf-r-" + replica, new Wire.Delete(chunkId).encode());
                eventos.accept("DESCONHECIDO;" + chunkId + ";" + replica);
            }
        }
        return desconhecidos;
    }

    /** Contagens por número de cópias que contam: [&lt;R, =R, &gt;R]. */
    public long[] distribuicaoCopias() {
        int r = Wire.r();
        long[] contagem = new long[3];
        for (Catalog.Entry entrada : catalog.entradas()) {
            int n = (int) entrada.replicas().stream().filter(registry::naoMorta).count();
            contagem[n < r ? 0 : n == r ? 1 : 2]++;
        }
        return contagem;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
