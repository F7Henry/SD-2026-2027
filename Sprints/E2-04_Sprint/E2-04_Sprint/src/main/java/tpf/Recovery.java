package tpf;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Recuperação a partir das réplicas.
 *
 * <ul>
 *   <li>{@link #recuperar(long, long)}: o líder está a funcionar; lê um intervalo
 *   de LSN pedindo os chunks às réplicas. Não lê selados/ nem registos.log.</li>
 *   <li>{@link #recuperarTudo()}: o disco do líder perdeu-se; reconstrói o
 *   catálogo e o registos.log a partir dos manifestos e inventários.</li>
 * </ul>
 *
 * <p>Os métodos bloqueiam à espera de respostas, mas sem segurar nenhum lock: as
 * respostas chegam nas threads do hub através de {@link Pedidos}.</p>
 */
public final class Recovery {
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final HeartbeatMonitor monitor;
    private final Publicador hub;
    private final Supplier<Set<String>> ligadas;
    private final Supplier<Set<String>> conhecidas;
    private final Pedidos pedidos;
    private final Despacho despacho;
    private final Reconciler reconciler;
    private final RegistoStore registoStore;
    private final Desafios desafios;
    private final VersaoManifesto versao;
    private final byte[] masterKey;
    private final Consumer<String> eventos;

    /** Pedidos MANIFESTO?/INVENTARIO? abertos (para réplicas que ligam a meio da janela). */
    private volatile String janelaManifesto;
    private volatile String janelaInventario;

    public Recovery(Catalog catalog, ReplicaRegistry registry, HeartbeatMonitor monitor,
                    Publicador hub, Supplier<Set<String>> ligadas,
                    Supplier<Set<String>> conhecidas, Pedidos pedidos, Despacho despacho,
                    Reconciler reconciler, RegistoStore registoStore, Desafios desafios,
                    VersaoManifesto versao, byte[] masterKey, Consumer<String> eventos) {
        this.catalog = Objects.requireNonNull(catalog);
        this.registry = Objects.requireNonNull(registry);
        this.monitor = monitor;
        this.hub = Objects.requireNonNull(hub);
        this.ligadas = Objects.requireNonNull(ligadas);
        this.conhecidas = Objects.requireNonNull(conhecidas);
        this.pedidos = Objects.requireNonNull(pedidos);
        this.despacho = Objects.requireNonNull(despacho);
        this.reconciler = Objects.requireNonNull(reconciler);
        this.registoStore = Objects.requireNonNull(registoStore);
        this.desafios = Objects.requireNonNull(desafios);
        this.versao = Objects.requireNonNull(versao);
        this.masterKey = masterKey.clone();
        this.eventos = Objects.requireNonNull(eventos);
    }

    // ------------------------------------------------------------------
    // Recuperação parcial
    // ------------------------------------------------------------------

    /** Resultado de /recuperar. */
    public record Resultado(List<Registo> registos, Set<String> replicasUsadas,
                            List<String> falhasIntegridade, List<String> emFalta) {
    }

    /** Chunk obtido e verificado: bytes cifrados, texto em claro e réplica de origem. */
    public record ChunkObtido(String replica, ChunkCrypto.SealedData selado, byte[] claro) {
    }

    public List<Registo> recuperar(long lsnDe, long lsnAte) {
        return recuperarDetalhado(lsnDe, lsnAte).registos();
    }

    public Resultado recuperarDetalhado(long lsnDe, long lsnAte) {
        if (lsnDe > lsnAte) {
            throw new IllegalArgumentException("de > ate");
        }
        List<Registo> registos = new ArrayList<>();
        Set<String> usadas = new LinkedHashSet<>();
        List<String> integridade = new ArrayList<>();
        List<String> emFalta = new ArrayList<>();
        long cobertoAte = lsnDe - 1;
        for (Catalog.Entry entrada : catalog.chunksEntre(lsnDe, lsnAte)) {
            long de = Math.max(lsnDe, entrada.lsnDe());
            long ate = Math.min(lsnAte, entrada.lsnAte());
            if (de > cobertoAte + 1) {
                emFalta.add(intervalo(cobertoAte + 1, de - 1) + " (sem chunk no catálogo)");
            }
            cobertoAte = Math.max(cobertoAte, ate);
            Optional<ChunkObtido> obtido = pedirChunk(entrada.chunkId(), entrada.replicas(),
                    integridade);
            if (obtido.isEmpty()) {
                eventos.accept("ERRO;recuperar;" + entrada.chunkId() + " sem cópia válida;"
                        + intervalo(de, ate));
                emFalta.add(intervalo(de, ate) + " (nenhuma cópia válida)");
                continue;
            }
            usadas.add(obtido.get().replica());
            for (Registo registo : Chunk.desserializar(obtido.get().claro())) {
                if (registo.lsn() >= lsnDe && registo.lsn() <= lsnAte) {
                    registos.add(registo);
                }
            }
        }
        if (cobertoAte < lsnAte) {
            emFalta.add(intervalo(cobertoAte + 1, lsnAte)
                    + " (ainda não selados/duráveis ou inexistentes)");
        }
        registos.sort(Comparator.comparingLong(Registo::lsn));
        return new Resultado(List.copyOf(registos), usadas, integridade, emFalta);
    }

    /**
     * Obtém um chunk das réplicas: as não MORTA que o têm, da mais rápida para a
     * mais lenta (HeartbeatMonitor). Para cada DATA, verifica primeiro
     * SHA-256(dados) = chunkId e só depois decifra (versão de chave, aad, tag GCM).
     * Falha de hash ou de autenticação → INTEGRIDADE e réplica seguinte; sem
     * resposta em ACK_TIMEOUT_MS → réplica seguinte, sem INTEGRIDADE.
     */
    public Optional<ChunkObtido> pedirChunk(String chunkId, List<String> copias,
                                            List<String> integridade) {
        Set<String> agora = ligadas.get();
        List<String> fontes = copias.stream()
                .filter(id -> registry.naoMorta(id) || agora.contains(id))
                .toList();
        if (monitor != null) {
            fontes = monitor.ordenar(fontes);
        }
        for (String replica : fontes) {
            String pedido = pedidos.novo();
            long inicio = System.currentTimeMillis();
            CompletableFuture<Wire.Data> resposta = pedidos.esperar(pedido, replica,
                    Wire.Data.class, Wire.ACK_TIMEOUT_MS);
            hub.publish("tpf-r-" + replica, new Wire.Fetch(pedido, chunkId).encode());
            Wire.Data data;
            try {
                data = resposta.get(Wire.ACK_TIMEOUT_MS + 500, TimeUnit.MILLISECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return Optional.empty();
            } catch (Exception semResposta) {
                continue;
            }
            if (monitor != null) {
                monitor.registarResposta(replica, System.currentTimeMillis() - inicio);
            }
            // 1) hash ANTES de decifrar
            if (!data.chunkId().equals(chunkId) || !Wire.sha256Hex(data.dados()).equals(chunkId)) {
                falhaIntegridade(chunkId, replica, "hash", integridade);
                continue;
            }
            // 2) versão de chave, aad e tag GCM
            try {
                byte[] claro = ChunkCrypto.open(masterKey, data.selado());
                return Optional.of(new ChunkObtido(replica, data.selado(), claro));
            } catch (IllegalArgumentException exception) {
                falhaIntegridade(chunkId, replica, "gcm", integridade);
            }
        }
        return Optional.empty();
    }

    private void falhaIntegridade(String chunkId, String replica, String motivo,
                                  List<String> integridade) {
        eventos.accept("INTEGRIDADE;" + chunkId + ";" + replica);
        integridade.add(chunkId.substring(0, 12) + " em " + replica + " (" + motivo + ")");
        // A cópia é retirada do catálogo (e apagada na réplica); o reconciliador repõe-a.
        reconciler.tratarCopiaInvalida(chunkId, replica);
    }

    // ------------------------------------------------------------------
    // Recuperação total
    // ------------------------------------------------------------------

    /** Ligado ao hub: uma réplica que subscreve a meio de uma janela recebe o pedido. */
    public void aoSubscrever(String id, String topico) {
        if (!topico.equals("tpf-r-" + id)) {
            return;
        }
        String manifesto = janelaManifesto;
        if (manifesto != null) {
            hub.publish(topico, new Wire.ManifestoPedido(manifesto).encode());
        }
        String inventario = janelaInventario;
        if (inventario != null) {
            hub.publish(topico, new Wire.InventarioPedido(inventario).encode());
        }
    }

    private record Recebido(String replica, Wire.Manifesto manifesto) {
    }

    /**
     * Executada no arranque quando master.key existe mas catalogo.txt não.
     * Devolve true se um manifesto válido foi encontrado e o estado reconstruído.
     */
    public boolean recuperarTudo() throws InterruptedException {
        eventos.accept("RECUPERACAO-INICIO;" + conhecidas.get().size() + " réplicas conhecidas");

        // 1. Esperar que as réplicas de replicas.txt voltem a ligar (OLA/DESAFIO/PROVA).
        esperarAte(() -> ligadas.get().containsAll(conhecidas.get()), Wire.ESPERA_MANIFESTO_MS);

        // 2. MANIFESTO? em tpf-ctl; recolher durante ESPERA_MANIFESTO_MS.
        List<Recebido> recebidos = Collections.synchronizedList(new ArrayList<>());
        despacho.setColetorManifestos((id, m) -> recebidos.add(new Recebido(id, m)));
        String pedidoManifesto = pedidos.novo();
        janelaManifesto = pedidoManifesto;
        try {
            for (int tentativa = 0; tentativa < 6; tentativa++) {
                hub.publish("tpf-ctl", new Wire.ManifestoPedido(pedidoManifesto).encode());
                Thread.sleep(Wire.ESPERA_MANIFESTO_MS);
                if (!recebidos.isEmpty() || !ligadas.get().isEmpty()) {
                    break;
                }
                eventos.accept("RECUPERACAO-ESPERA;sem réplicas ligadas");
            }
        } finally {
            janelaManifesto = null;
            despacho.setColetorManifestos(null);
        }

        // 3. Escolher a versão mais alta que autentica.
        List<Recebido> ordem = new ArrayList<>(recebidos);
        if (!Wire.falha(5)) {
            ordem.sort(Comparator.comparingLong((Recebido x) -> x.manifesto().versao()).reversed());
        }
        Recebido escolhido = null;
        byte[] claroEscolhido = null;
        for (Recebido candidato : ordem) {
            Optional<byte[]> claro = abrirManifesto(candidato);
            if (claro.isPresent()) {
                escolhido = candidato;
                claroEscolhido = claro.get();
                break;
            }
        }
        if (escolhido == null) {
            eventos.accept("ERRO;recuperação total sem manifesto válido ("
                    + recebidos.size() + " recebidos)");
            catalog.gravarAtomico();
            return false;
        }
        // Os que vinham antes do escolhido já foram registados em abrirManifesto.
        for (Recebido outro : ordem.subList(ordem.indexOf(escolhido) + 1, ordem.size())) {
            String motivo = Wire.falha(5) ? "não verificado (Falha 5)"
                    : outro.manifesto().versao() < escolhido.manifesto().versao()
                    ? "antigo" : "repetido";
            eventos.accept("MANIFESTO-IGNORADO;" + outro.replica() + ";v"
                    + outro.manifesto().versao() + ";" + motivo);
        }
        long versaoRecuperada = catalog.deManifesto(claroEscolhido);
        versao.garantirAcimaDe(versaoRecuperada);
        eventos.accept("MANIFESTO-ESCOLHIDO;" + escolhido.replica() + ";v" + versaoRecuperada
                + ";" + catalog.entradas().size() + " chunks");

        // 4. INVENTARIO? para incorporar alterações posteriores ao manifesto.
        Map<String, List<String>> inventarios = new ConcurrentHashMap<>();
        String pedidoInventario = pedidos.novo();
        pedidos.ouvir(pedidoInventario, (id, mensagem) ->
                inventarios.put(id, ((Wire.Inventario) mensagem).chunkIds()));
        janelaInventario = pedidoInventario;
        try {
            hub.publish("tpf-ctl", new Wire.InventarioPedido(pedidoInventario).encode());
            esperarAte(() -> inventarios.keySet().containsAll(ligadas.get()),
                    Wire.ESPERA_MANIFESTO_MS);
        } finally {
            janelaInventario = null;
            pedidos.cancelar(pedidoInventario);
        }
        reconciler.inventariosEmEspera().forEach(inventarios::putIfAbsent);

        Map<String, Set<String>> desconhecidos = new TreeMap<>();
        for (Map.Entry<String, List<String>> inventario : new TreeMap<>(inventarios).entrySet()) {
            for (String chunkId : reconciler.aplicarInventario(inventario.getKey(),
                    inventario.getValue(), false)) {
                desconhecidos.computeIfAbsent(chunkId, k -> new LinkedHashSet<>())
                        .add(inventario.getKey());
            }
        }

        // 4b. Chunks posteriores ao manifesto: só o líder os consegue abrir, por isso
        // um chunk que autentica é genuíno e é adotado em vez de apagado.
        Map<String, ChunkObtido> jaObtidos = new HashMap<>();
        List<String> semFalhas = new ArrayList<>();
        for (Map.Entry<String, Set<String>> desconhecido : desconhecidos.entrySet()) {
            Optional<ChunkObtido> obtido = pedirChunk(desconhecido.getKey(),
                    List.copyOf(desconhecido.getValue()), semFalhas);
            if (obtido.isEmpty()) {
                continue;
            }
            List<Registo> registos = Chunk.desserializar(obtido.get().claro());
            List<String> copias = List.copyOf(desconhecido.getValue());
            Catalog.Entry entrada = new Catalog.Entry(desconhecido.getKey(),
                    registos.get(0).lsn(), registos.get(registos.size() - 1).lsn(),
                    obtido.get().selado().ciphertext().length, copias,
                    copias.size() >= Wire.ackNecessarios() ? "DURAVEL" : "SELADO");
            catalog.adicionar(entrada);
            jaObtidos.put(entrada.chunkId(), obtido.get());
            eventos.accept("ADOTADO;" + entrada.chunkId() + ";" + entrada.lsnDe() + ";"
                    + entrada.lsnAte() + ";" + String.join(",", copias));
        }

        // 5. Obter todos os chunks do catálogo.
        TreeMap<Long, Registo> porLsn = new TreeMap<>();
        for (Catalog.Entry entrada : catalog.chunksEntre(0, Long.MAX_VALUE)) {
            ChunkObtido obtido = jaObtidos.get(entrada.chunkId());
            if (obtido == null) {
                obtido = pedirChunk(entrada.chunkId(), entrada.replicas(), new ArrayList<>())
                        .orElse(null);
            }
            if (obtido == null) {
                eventos.accept("ERRO;recuperação;" + entrada.chunkId() + " sem cópia válida;"
                        + intervalo(entrada.lsnDe(), entrada.lsnAte()));
                continue;
            }
            for (Registo registo : Chunk.desserializar(obtido.claro())) {
                porLsn.put(registo.lsn(), registo);
            }
            if (desafios.restantes(entrada.chunkId()) == 0) {
                desafios.gerar(entrada.chunkId(), obtido.selado().ciphertext());
            }
        }

        // 6. Reescrever registos.log e catalogo.txt e retomar no LSN seguinte.
        List<Registo> registos = new ArrayList<>(porLsn.values());
        long ultimo = Math.max(registos.isEmpty() ? -1 : porLsn.lastKey(), catalog.ultimoLsn());
        registoStore.substituirTodos(registos, ultimo + 1);
        catalog.gravarAtomico();
        eventos.accept("RECUPERADO;" + (registos.isEmpty() ? "-" : porLsn.firstKey()) + ";"
                + (registos.isEmpty() ? "-" : porLsn.lastKey()) + ";" + registos.size());
        List<String> lacunas = lacunas(porLsn);
        if (!lacunas.isEmpty()) {
            eventos.accept("ERRO;recuperação com LSN em falta;" + String.join(",", lacunas));
        }
        return true;
    }

    /**
     * Abre um manifesto recebido: hash antes de decifrar, depois GCM com a master
     * key, e por fim confirma que a versão cifrada lá dentro é a do campo em claro
     * (uma réplica não pode reapresentar um manifesto antigo com um número maior).
     */
    private Optional<byte[]> abrirManifesto(Recebido recebido) {
        Wire.Manifesto m = recebido.manifesto();
        String motivo;
        if (!Wire.sha256Hex(m.dados()).equals(m.chunkId())) {
            motivo = "hash";
        } else {
            try {
                byte[] claro = ChunkCrypto.open(masterKey, m.selado());
                if (Catalog.lerManifesto(claro).versao() == m.versao()) {
                    return Optional.of(claro);
                }
                motivo = "versão em claro diferente da cifrada";
            } catch (IllegalArgumentException exception) {
                motivo = "não autentica";
            }
        }
        eventos.accept("MANIFESTO-IGNORADO;" + recebido.replica() + ";v" + m.versao() + ";"
                + motivo);
        return Optional.empty();
    }

    private static void esperarAte(Supplier<Boolean> condicao, long maximoMs)
            throws InterruptedException {
        long limite = System.currentTimeMillis() + maximoMs;
        while (System.currentTimeMillis() < limite && !condicao.get()) {
            Thread.sleep(100);
        }
    }

    private static List<String> lacunas(TreeMap<Long, Registo> porLsn) {
        List<String> resultado = new ArrayList<>();
        long anterior = -1;
        for (long lsn : porLsn.keySet()) {
            if (lsn > anterior + 1) {
                resultado.add(intervalo(anterior + 1, lsn - 1));
            }
            anterior = lsn;
        }
        return resultado;
    }

    static String intervalo(long de, long ate) {
        return de == ate ? Long.toString(de) : de + "-" + ate;
    }
}
