package tpf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/**
 * Núcleo do líder, independente do Discord: registo durável, selagem, colocação,
 * reconciliação e recuperação. O {@link LeaderBot} é o adaptador Discord.
 *
 * <p>Todos os ficheiros ficam em {@code pasta}: master.key, registos.log,
 * eventos-lider.txt, selados/, catalogo.txt, replicas.txt, desafios.txt e
 * manifesto-versao.txt.</p>
 */
public final class Lider implements AutoCloseable {

    /** O que o líder precisa do hub (implementado por {@link PubSubHub}). */
    public interface Transporte extends Publicador {
        Set<String> autenticadas();

        Set<String> replicaIds();

        void setOuvinteSubscricao(BiConsumer<String, String> ouvinte);

        default void iniciar() {
        }
    }

    private final Path pasta;
    private final RegistoStore registoStore;
    private final byte[] masterKey;
    private final Path sealedDirectory;
    private final ScheduledExecutorService selagem;
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final HeartbeatMonitor monitor;
    private final Pedidos pedidos;
    private final Desafios desafios;
    private final VersaoManifesto versaoManifesto;
    private final Transporte transporte;
    private final ReplicationCoordinator coordinator;
    private final Despacho despacho;
    private final Reconciler reconciler;
    private final Recovery recovery;
    private final boolean recuperacaoTotal;
    private Chunk chunk = new Chunk();

    /**
     * @param criarTransporte recebe o recetor das mensagens de tpf-lider e o
     *                        destino dos eventos, e devolve o hub
     */
    public Lider(Path pasta,
                 BiFunction<BiConsumer<String, String>, Consumer<String>, Transporte> criarTransporte) {
        this.pasta = Objects.requireNonNull(pasta, "pasta");
        Path catalogPath = pasta.resolve("catalogo.txt");
        Path masterKeyPath = pasta.resolve(System.getProperty("tpf.masterKey", "master.key"));
        // Recuperação total: master.key existe mas catalogo.txt não (disco do líder perdido).
        this.recuperacaoTotal = Files.exists(masterKeyPath) && !Files.exists(catalogPath);
        this.registoStore = new RegistoStore(pasta.resolve("registos.log"),
                pasta.resolve("eventos-lider.txt"));
        this.masterKey = Wire.loadOrCreateMasterKey(masterKeyPath);
        this.sealedDirectory = pasta.resolve("selados");
        this.selagem = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "tpf-selagem");
            thread.setDaemon(true);
            return thread;
        });
        this.catalog = new Catalog(catalogPath);
        Consumer<String> sink = this::evento;
        this.registry = new ReplicaRegistry(sink);
        this.monitor = new HeartbeatMonitor(registry);
        this.pedidos = new Pedidos();
        this.desafios = new Desafios(pasta.resolve("desafios.txt"));
        this.versaoManifesto = new VersaoManifesto(pasta.resolve("manifesto-versao.txt"));

        // O hub entrega as mensagens de tpf-lider ao despacho, criado logo a seguir.
        Despacho[] despachoRef = new Despacho[1];
        this.transporte = criarTransporte.apply(
                (id, mensagem) -> despachoRef[0].receber(id, mensagem), sink);
        this.coordinator = new ReplicationCoordinator(transporte, registry, catalog,
                sealedDirectory, sink);
        this.despacho = new Despacho(coordinator, registry, monitor, pedidos, sink);
        despachoRef[0] = despacho;
        this.reconciler = new Reconciler(catalog, registry, coordinator, transporte, pedidos,
                monitor, desafios, versaoManifesto, sealedDirectory, masterKey, sink);
        despacho.setReconciler(reconciler);
        this.recovery = new Recovery(catalog, registry, monitor, transporte,
                transporte::autenticadas, transporte::replicaIds, pedidos, despacho, reconciler,
                registoStore, desafios, versaoManifesto, masterKey, sink);
        transporte.setOuvinteSubscricao(recovery::aoSubscrever);
        transporte.replicaIds().forEach(registry::register);
        transporte.iniciar();
    }

    /**
     * Segunda fase do arranque: recuperação total (se for o caso), ativação do
     * reconciliador e do temporizador de selagem. Bloqueia durante a recuperação.
     */
    public void arrancar() throws InterruptedException {
        if (recuperacaoTotal) {
            System.out.println("catalogo.txt não existe e master.key existe: recuperação total...");
            boolean ok = recovery.recuperarTudo();
            System.out.println(ok ? "Recuperação total concluída; próximo LSN = "
                    + registoStore.proximoLsn() : "Recuperação total sem manifesto válido.");
        } else if (!Files.exists(pasta.resolve("catalogo.txt"))) {
            catalog.gravarAtomico();
        }
        reconciler.ativar();
        selagem.scheduleAtFixedRate(this::sealIfExpired, Math.min(1_000, Wire.SELAGEM_MS),
                Math.min(1_000, Wire.SELAGEM_MS), TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------
    // Escrita (E2-02/E2-03)
    // ------------------------------------------------------------------

    /** /registar e mensagens de #arquivo: LSN, fsync em registos.log, chunk aberto. */
    public synchronized Registo registar(String autor, String canal, String texto) {
        Registo registo = registoStore.registar(autor, canal, texto);
        boolean excedeuLimite = chunk.adicionar(registo);
        if (excedeuLimite) {
            selarChunk();
        }
        return registo;
    }

    private synchronized void sealIfExpired() {
        try {
            if (!chunk.vazio() && chunk.deveSelarPorTempo(Instant.now())) {
                selarChunk();
            }
        } catch (RuntimeException exception) {
            evento("ERRO selagem: " + exception.getMessage());
        }
    }

    /** Sela já o chunk aberto (se tiver registos). Usado nos testes. */
    public synchronized void selarAgora() {
        if (!chunk.vazio()) {
            selarChunk();
        }
    }

    private void selarChunk() {
        Chunk current = chunk;
        byte[] padded = current.serializar();
        ChunkCrypto.SealedData sealed = Sealed.write(sealedDirectory, masterKey, padded);
        List<Registo> records = current.registos();
        registoStore.evento("SELADO", "chunkId=" + sealed.chunkId()
                + ",lsnDe=" + records.get(0).lsn()
                + ",lsnAte=" + records.get(records.size() - 1).lsn()
                + ",tamanho=" + sealed.ciphertext().length);
        chunk = new Chunk();
        // Desafios de posse pré-calculados agora, enquanto o líder tem os bytes.
        desafios.gerar(sealed.chunkId(), sealed.ciphertext());
        coordinator.chunkSealed(new Catalog.Entry(sealed.chunkId(),
                records.get(0).lsn(), records.get(records.size() - 1).lsn(),
                sealed.ciphertext().length, List.of(), "SELADO"));
    }

    // ------------------------------------------------------------------
    // Comandos
    // ------------------------------------------------------------------

    public Recovery.Resultado recuperar(long de, long ate) {
        return recovery.recuperarDetalhado(de, ate);
    }

    /** /config r: altera R; o reconciliador converge nas rondas seguintes. */
    public int configurarR(int novo) {
        int antigo = Wire.r();
        Wire.setR(novo);
        evento("CONFIG;r;" + antigo + ";" + novo);
        return antigo;
    }

    /** /replica-remover: a réplica deixa de contar; o reconciliador repõe as cópias. */
    public void esquecerReplica(String id) {
        registry.remove(id);
        evento("REPLICA-REMOVIDA;" + id);
    }

    public String estado() {
        registry.atualizarEstados(System.currentTimeMillis());
        int r = Wire.r();
        List<Catalog.Entry> entradas = catalog.entradas();
        StringBuilder response = new StringBuilder("**Réplicas**\n");
        for (ReplicaRegistry.ReplicaSnapshot replica : registry.snapshots()) {
            long chunks = entradas.stream()
                    .filter(entrada -> entrada.replicas().contains(replica.id())).count();
            response.append("- ").append(replica.id()).append(": ").append(replica.state())
                    .append(" — ").append(replica.used()).append("/")
                    .append(replica.quota()).append(" bytes, ")
                    .append(chunks).append(" chunks, manifesto v")
                    .append(replica.versaoManifesto()).append('\n');
        }
        long[] distribuicao = reconciler.distribuicaoCopias();
        response.append("**Chunks:** SELADO ").append(catalog.count("SELADO"))
                .append(", DURAVEL ").append(catalog.count("DURAVEL"))
                .append(", subreplicados ").append(distribuicao[0]).append('\n')
                .append("**Cópias (R = ").append(r).append(", réplicas não MORTA):** <R ")
                .append(distribuicao[0]).append(" · =R ").append(distribuicao[1])
                .append(" · >R ").append(distribuicao[2]).append('\n')
                .append("**Manifesto:** v").append(reconciler.versaoPublicada())
                .append(" · **Reparações em curso:** ").append(reconciler.reparacoesEmCurso());
        return response.toString();
    }

    public long numeroReplicas() {
        return registry.snapshots().size();
    }

    // ------------------------------------------------------------------
    // Eventos
    // ------------------------------------------------------------------

    /**
     * Grava um evento em eventos-lider.txt como {@code instante;TIPO;detalhe}. Aceita
     * "TIPO detalhe" (formato do E2-03) e "TIPO;detalhe" (formato do E2-04).
     */
    public void evento(String linha) {
        int espaco = linha.indexOf(' ');
        int ponto = linha.indexOf(';');
        int corte = espaco < 0 ? ponto : ponto < 0 ? espaco : Math.min(espaco, ponto);
        try {
            if (corte < 0) {
                registoStore.evento(linha, "");
            } else {
                registoStore.evento(linha.substring(0, corte), linha.substring(corte + 1));
            }
        } catch (RuntimeException exception) {
            System.err.println("Evento perdido: " + linha + " (" + exception.getMessage() + ")");
        }
    }

    // Acesso para testes e ferramentas.
    Catalog catalog() {
        return catalog;
    }

    ReplicaRegistry registry() {
        return registry;
    }

    Reconciler reconciler() {
        return reconciler;
    }

    RegistoStore registoStore() {
        return registoStore;
    }

    Despacho despacho() {
        return despacho;
    }

    HeartbeatMonitor monitor() {
        return monitor;
    }

    @Override
    public void close() {
        selagem.shutdownNow();
        reconciler.close();
        monitor.close();
        coordinator.close();
    }
}
