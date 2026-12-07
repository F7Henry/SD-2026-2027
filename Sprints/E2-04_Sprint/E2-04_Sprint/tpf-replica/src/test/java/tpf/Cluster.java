package tpf;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

/**
 * Simulação em memória para os testes do E2-04: um {@link Lider} verdadeiro e
 * {@link ReplicaService} verdadeiros, ligados por um hub em memória em vez do
 * WebSocket. Tal como no hub real, as mensagens de cada ligação são entregues
 * por ordem e de forma assíncrona (uma thread por sentido e por réplica).
 */
final class Cluster implements AutoCloseable {
    final Path raiz;
    final Path pastaLider;
    final MemHub hub = new MemHub();
    final Map<String, ReplicaService> replicas = new ConcurrentHashMap<>();
    Lider lider;

    Cluster(Path raiz) throws IOException {
        this.raiz = raiz;
        this.pastaLider = raiz.resolve("lider");
        Files.createDirectories(pastaLider);
    }

    void arrancarLider() throws InterruptedException {
        lider = new Lider(pastaLider, (recetor, eventos) -> {
            hub.recetor = recetor;
            return hub;
        });
        lider.arrancar();
    }

    /** Arranque do líder sem esperar pela recuperação (corre noutra thread). */
    Thread arrancarLiderEmFundo() {
        lider = new Lider(pastaLider, (recetor, eventos) -> {
            hub.recetor = recetor;
            return hub;
        });
        Thread thread = new Thread(() -> {
            try {
                lider.arrancar();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        });
        thread.start();
        return thread;
    }

    /** "kill -9" do líder: pára tudo sem selar o chunk aberto. */
    void matarLider() {
        lider.close();
        hub.recetor = null;
    }

    /** Apaga tudo no disco do líder exceto master.key (replicas.txt está no MemHub). */
    void apagarDiscoLider() throws IOException {
        try (Stream<Path> ficheiros = Files.walk(pastaLider)) {
            for (Path p : ficheiros.sorted(Comparator.reverseOrder()).toList()) {
                if (!p.equals(pastaLider) && !p.getFileName().toString().equals("master.key")) {
                    Files.delete(p);
                }
            }
        }
    }

    void ligar(String id, long quota) {
        ReplicaService servico = new ReplicaService(id, URI.create("ws://memoria"), quota, "t",
                raiz);
        replicas.put(id, servico);
        hub.conhecidas.add(id);
        hub.ligar(id, servico);
        servico.iniciarEmMemoria(mensagem -> hub.daReplica(id, mensagem));
    }

    /** "kill -9" de uma réplica. */
    void matar(String id) {
        ReplicaService servico = replicas.remove(id);
        hub.desligar(id);
        if (servico != null) {
            servico.close();
        }
    }

    Path chunks(String id) {
        return raiz.resolve("dados-" + id).resolve("chunks");
    }

    List<String> eventosLider(String tipo) {
        Path ficheiro = pastaLider.resolve("eventos-lider.txt");
        try {
            if (!Files.exists(ficheiro)) {
                return List.of();
            }
            return Files.readAllLines(ficheiro, StandardCharsets.UTF_8).stream()
                    .filter(linha -> linha.split(";", 3).length >= 2
                            && linha.split(";", 3)[1].equals(tipo))
                    .toList();
        } catch (IOException exception) {
            throw new IllegalStateException(exception);
        }
    }

    /**
     * true se cada chunk do catálogo tem exatamente R cópias, cada cópia existe no
     * disco da réplica com o SHA-256 certo, e nenhuma réplica tem chunks a mais.
     */
    boolean consistente() {
        int r = Wire.r();
        Map<String, List<String>> reais = new ConcurrentHashMap<>();
        for (String id : replicas.keySet()) {
            Path dir = chunks(id);
            if (!Files.isDirectory(dir)) {
                continue;
            }
            try (Stream<Path> ficheiros = Files.list(dir)) {
                for (Path p : ficheiros.filter(f -> f.toString().endsWith(".bin")).toList()) {
                    String chunkId = p.getFileName().toString().replace(".bin", "");
                    if (Wire.sha256Hex(Files.readAllBytes(p)).equals(chunkId)) {
                        reais.computeIfAbsent(chunkId, k -> new ArrayList<>()).add(id);
                    } else {
                        return false;
                    }
                }
            } catch (IOException exception) {
                return false;
            }
        }
        List<Catalog.Entry> entradas = lider.catalog().entradas();
        if (reais.size() != entradas.size()) {
            return false;
        }
        for (Catalog.Entry entrada : entradas) {
            List<String> copias = entrada.replicas();
            List<String> real = reais.getOrDefault(entrada.chunkId(), List.of());
            if (copias.size() != r || real.size() != r || !Set.copyOf(copias).equals(Set.copyOf(real))) {
                return false;
            }
        }
        return true;
    }

    static void esperar(BooleanSupplier condicao, long maximoMs, String descricao)
            throws InterruptedException {
        long limite = System.currentTimeMillis() + maximoMs;
        while (System.currentTimeMillis() < limite) {
            if (condicao.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Timeout à espera de: " + descricao);
    }

    @Override
    public void close() {
        replicas.keySet().forEach(this::matar);
        if (lider != null) {
            lider.close();
        }
        hub.fechar();
    }

    /** Hub em memória com a mesma semântica de tópicos do PubSubHub. */
    static final class MemHub implements Lider.Transporte {
        volatile BiConsumer<String, String> recetor;
        volatile BiConsumer<String, String> ouvinte = (id, topico) -> { };
        final Set<String> conhecidas = ConcurrentHashMap.newKeySet();
        private final Map<String, ReplicaService> ligadas = new ConcurrentHashMap<>();
        private final Map<String, Set<String>> subscricoes = new ConcurrentHashMap<>();
        private final Map<String, ExecutorService> paraReplica = new ConcurrentHashMap<>();
        private final Map<String, ExecutorService> paraLider = new ConcurrentHashMap<>();

        void ligar(String id, ReplicaService servico) {
            ligadas.put(id, servico);
            paraReplica.put(id, Executors.newSingleThreadExecutor());
            paraLider.put(id, Executors.newSingleThreadExecutor());
        }

        void desligar(String id) {
            ligadas.remove(id);
            subscricoes.values().forEach(ids -> ids.remove(id));
            ExecutorService a = paraReplica.remove(id);
            ExecutorService b = paraLider.remove(id);
            if (a != null) {
                a.shutdownNow();
            }
            if (b != null) {
                b.shutdownNow();
            }
        }

        /** Mensagem enviada por uma réplica (SUB;... ou PUB;tpf-lider;...). */
        void daReplica(String id, String texto) {
            ExecutorService fila = paraLider.get(id);
            if (fila == null) {
                return;
            }
            try {
                fila.execute(() -> {
                    if (texto.startsWith("SUB;")) {
                        String topico = texto.substring(4);
                        subscricoes.computeIfAbsent(topico, k -> ConcurrentHashMap.newKeySet())
                                .add(id);
                        ouvinte.accept(id, topico);
                    } else if (texto.startsWith("PUB;tpf-lider;")) {
                        BiConsumer<String, String> atual = recetor;
                        if (atual != null) {
                            atual.accept(id, texto.substring("PUB;tpf-lider;".length()));
                        }
                    }
                });
            } catch (java.util.concurrent.RejectedExecutionException ignored) {
                // réplica desligada entretanto
            }
        }

        @Override
        public void publish(String topico, String mensagem) {
            for (String id : subscricoes.getOrDefault(topico, Set.of())) {
                ReplicaService servico = ligadas.get(id);
                ExecutorService fila = paraReplica.get(id);
                if (servico == null || fila == null) {
                    continue;
                }
                try {
                    fila.execute(() -> servico.receber("PUB;" + topico + ";" + mensagem));
                } catch (java.util.concurrent.RejectedExecutionException ignored) {
                    // réplica desligada entretanto
                }
            }
        }

        @Override
        public Set<String> autenticadas() {
            return Set.copyOf(ligadas.keySet());
        }

        @Override
        public Set<String> replicaIds() {
            return Set.copyOf(conhecidas);
        }

        @Override
        public void setOuvinteSubscricao(BiConsumer<String, String> ouvinte) {
            this.ouvinte = ouvinte;
        }

        void fechar() {
            paraReplica.values().forEach(ExecutorService::shutdownNow);
            paraLider.values().forEach(ExecutorService::shutdownNow);
        }
    }
}
