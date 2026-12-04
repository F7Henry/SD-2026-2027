package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Índice persistente, no líder, dos chunks selados e das suas cópias confirmadas.
 *
 * <p>Todos os métodos são {@code synchronized}: cada alteração (memória + ficheiro)
 * é uma única secção crítica e quem lê obtém sempre entradas imutáveis e
 * coerentes. Cada alteração reescreve {@code catalogo.txt} de forma atómica
 * (ficheiro temporário + ATOMIC_MOVE).</p>
 */
public final class Catalog {
    static final String MANIFESTO_MAGIC = "TPF-MANIFESTO-v1";

    private final Path path;
    private final Map<String, Entry> entries = new LinkedHashMap<>();
    /** Incrementado a cada alteração; o reconciliador usa-o para saber se publica manifesto. */
    private long modificacoes;

    public Catalog(Path path) {
        this.path = Objects.requireNonNull(path, "path");
        load();
    }

    public synchronized void adicionar(Entry entry) {
        Objects.requireNonNull(entry, "entry");
        if (entries.putIfAbsent(entry.chunkId(), entry) != null) {
            throw new IllegalArgumentException("Chunk já existe no catálogo: " + entry.chunkId());
        }
        try {
            gravarAtomico();
        } catch (RuntimeException exception) {
            entries.remove(entry.chunkId());
            throw exception;
        }
    }

    /**
     * Acrescenta uma cópia confirmada. O estado passa a DURAVEL quando as cópias
     * atingem max(W_MIN, ⌊R/2⌋+1). DURAVEL é monótono: perder cópias torna o chunk
     * subreplicado, não o devolve a SELADO.
     */
    public synchronized boolean confirmar(String chunkId, String replicaId) {
        Entry current = required(chunkId);
        if (current.replicas().contains(replicaId)) {
            return false;
        }
        List<String> replicas = new ArrayList<>(current.replicas());
        replicas.add(replicaId);
        String state = current.state().equals("DURAVEL")
                || replicas.size() >= Wire.ackNecessarios() ? "DURAVEL" : "SELADO";
        substituir(current, current.with(replicas, state));
        return true;
    }

    /** Usado pelo reconciliador (reparação e inventário). Igual a {@link #confirmar}. */
    public synchronized boolean adicionarReplica(String chunkId, String replicaId) {
        return confirmar(chunkId, replicaId);
    }

    /** Retira uma cópia (DELETE de excesso, POSSE_FALHOU, INTEGRIDADE, réplica MORTA). */
    public synchronized boolean removerReplica(String chunkId, String replicaId) {
        Entry current = entries.get(chunkId);
        if (current == null || !current.replicas().contains(replicaId)) {
            return false;
        }
        List<String> replicas = new ArrayList<>(current.replicas());
        replicas.remove(replicaId);
        substituir(current, current.with(replicas, current.state()));
        return true;
    }

    public synchronized boolean contem(String chunkId) {
        return entries.containsKey(chunkId);
    }

    public synchronized Entry get(String chunkId) {
        return required(chunkId);
    }

    public synchronized List<Entry> entradas() {
        return List.copyOf(entries.values());
    }

    public synchronized List<String> copias(String chunkId) {
        return required(chunkId).replicas();
    }

    /** Cópias em réplicas VIVA ou SUSPEITA (as MORTA e as desconhecidas não contam). */
    public List<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        List<String> copias = copias(chunkId);
        return copias.stream().filter(registry::naoMorta).toList();
    }

    /** Chunks que cobrem pelo menos um LSN de [lsnDe, lsnAte], ordenados por LSN. */
    public synchronized List<Entry> chunksEntre(long lsnDe, long lsnAte) {
        return entries.values().stream()
                .filter(entry -> entry.lsnAte() >= lsnDe && entry.lsnDe() <= lsnAte)
                .sorted(Comparator.comparingLong(Entry::lsnDe))
                .toList();
    }

    public synchronized long count(String state) {
        return entries.values().stream().filter(entry -> entry.state().equals(state)).count();
    }

    public synchronized long subreplicados() {
        int r = Wire.r();
        return entries.values().stream().filter(entry -> entry.replicas().size() < r).count();
    }

    public synchronized long modificacoes() {
        return modificacoes;
    }

    /** Maior lsnAte do catálogo, ou -1 se estiver vazio. */
    public synchronized long ultimoLsn() {
        return entries.values().stream().mapToLong(Entry::lsnAte).max().orElse(-1);
    }

    // ------------------------------------------------------------------
    // Manifesto
    // ------------------------------------------------------------------

    /**
     * Serializa o catálogo completo para ser cifrado como manifesto.
     *
     * <p>Formato (UTF-8), completado com bytes 0 até um múltiplo de PAD_BYTES:</p>
     * <pre>
     * TPF-MANIFESTO-v1
     * versao;&lt;n&gt;
     * entradas;&lt;k&gt;
     * chunkId;lsnDe;lsnAte;tamanho;replicas;estado   (k linhas, como catalogo.txt)
     * </pre>
     * A versão vai também dentro do texto cifrado: assim um manifesto antigo não
     * pode ser reapresentado com um número de versão maior no campo em claro.
     */
    public synchronized byte[] paraManifesto(long versao) {
        StringBuilder texto = new StringBuilder(MANIFESTO_MAGIC).append('\n')
                .append("versao;").append(versao).append('\n')
                .append("entradas;").append(entries.size()).append('\n');
        for (Entry entry : entries.values()) {
            texto.append(linha(entry)).append('\n');
        }
        byte[] raw = texto.toString().getBytes(StandardCharsets.UTF_8);
        int padded = ((raw.length + Wire.PAD_BYTES - 1) / Wire.PAD_BYTES) * Wire.PAD_BYTES;
        byte[] result = new byte[Math.max(padded, Wire.PAD_BYTES)];
        System.arraycopy(raw, 0, result, 0, raw.length);
        return result;
    }

    /** Lê um manifesto decifrado sem alterar o catálogo. */
    public static Manifesto lerManifesto(byte[] plaintext) {
        int fim = plaintext.length;
        while (fim > 0 && plaintext[fim - 1] == 0) {
            fim--;
        }
        String[] linhas = new String(plaintext, 0, fim, StandardCharsets.UTF_8).split("\n", -1);
        if (linhas.length < 3 || !linhas[0].equals(MANIFESTO_MAGIC)
                || !linhas[1].startsWith("versao;") || !linhas[2].startsWith("entradas;")) {
            throw new IllegalArgumentException("Manifesto com formato inválido");
        }
        long versao = Long.parseLong(linhas[1].substring("versao;".length()));
        int n = Integer.parseInt(linhas[2].substring("entradas;".length()));
        List<Entry> lidas = new ArrayList<>();
        for (int i = 3; i < linhas.length; i++) {
            if (!linhas[i].isEmpty()) {
                lidas.add(parse(linhas[i]));
            }
        }
        if (lidas.size() != n) {
            throw new IllegalArgumentException("Manifesto com número de entradas errado");
        }
        return new Manifesto(versao, List.copyOf(lidas));
    }

    /**
     * Substitui o conteúdo do catálogo pelo de um manifesto decifrado e reescreve
     * catalogo.txt. Devolve a versão contida no manifesto.
     */
    public synchronized long deManifesto(byte[] plaintext) {
        Manifesto manifesto = lerManifesto(plaintext);
        Map<String, Entry> anteriores = new LinkedHashMap<>(entries);
        entries.clear();
        for (Entry entry : manifesto.entradas()) {
            entries.put(entry.chunkId(), entry);
        }
        try {
            gravarAtomico();
        } catch (RuntimeException exception) {
            entries.clear();
            entries.putAll(anteriores);
            throw exception;
        }
        return manifesto.versao();
    }

    public record Manifesto(long versao, List<Entry> entradas) {
    }

    // ------------------------------------------------------------------
    // Persistência
    // ------------------------------------------------------------------

    public synchronized void gravarAtomico() {
        Path absolute = path.toAbsolutePath();
        Path parent = absolute.getParent();
        Path temporary = absolute.resolveSibling(absolute.getFileName() + ".tmp");
        try {
            if (parent != null) {
                Files.createDirectories(parent);
            }
            StringBuilder output = new StringBuilder();
            for (Entry entry : entries.values()) {
                output.append(linha(entry)).append(System.lineSeparator());
            }
            Files.writeString(temporary, output, StandardCharsets.UTF_8);
            Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            modificacoes++;
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível gravar atomicamente " + path,
                    exception);
        }
    }

    private void substituir(Entry anterior, Entry nova) {
        entries.put(nova.chunkId(), nova);
        try {
            gravarAtomico();
        } catch (RuntimeException exception) {
            entries.put(anterior.chunkId(), anterior);
            throw exception;
        }
    }

    private static String linha(Entry entry) {
        return entry.chunkId() + ';' + entry.lsnDe() + ';' + entry.lsnAte() + ';'
                + entry.tamanho() + ';' + String.join(",", entry.replicas()) + ';'
                + entry.state();
    }

    private static Entry parse(String line) {
        String[] fields = line.trim().split(";", -1);
        if (fields.length != 6) {
            throw new IllegalArgumentException("Linha de catálogo inválida: " + line);
        }
        List<String> replicas = fields[4].isEmpty()
                ? List.of() : List.of(fields[4].split(",", -1));
        return new Entry(fields[0], Long.parseLong(fields[1]), Long.parseLong(fields[2]),
                Long.parseLong(fields[3]), replicas, fields[5]);
    }

    private void load() {
        if (!Files.exists(path)) {
            return;
        }
        try {
            for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                Entry entry = parse(line);
                if (entries.putIfAbsent(entry.chunkId(), entry) != null) {
                    throw new IllegalStateException("Chunk duplicado em catalogo.txt: "
                            + entry.chunkId());
                }
            }
        } catch (IOException | IllegalArgumentException exception) {
            throw new IllegalStateException("Não foi possível carregar o catálogo " + path,
                    exception);
        }
    }

    private Entry required(String chunkId) {
        Entry entry = entries.get(chunkId);
        if (entry == null) {
            throw new IllegalArgumentException("Chunk inexistente no catálogo: " + chunkId);
        }
        return entry;
    }

    /** Entrada do catálogo (nome pedido no enunciado: EntradaCatalogo). */
    public record Entry(String chunkId, long lsnDe, long lsnAte, long tamanho,
                        List<String> replicas, String state) {
        public Entry {
            if (chunkId == null || !chunkId.matches("[0-9a-f]{64}")
                    || lsnDe < 0 || lsnAte < lsnDe || tamanho <= 0
                    || replicas == null || state == null
                    || !(state.equals("SELADO") || state.equals("DURAVEL"))) {
                throw new IllegalArgumentException("Entrada de catálogo inválida");
            }
            replicas = List.copyOf(replicas);
        }

        Entry with(List<String> newReplicas, String newState) {
            return new Entry(chunkId, lsnDe, lsnAte, tamanho, newReplicas, newState);
        }
    }
}
