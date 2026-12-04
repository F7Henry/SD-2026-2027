package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Ferramenta de análise. Só lê ficheiros; nunca fala com o líder nem com as réplicas.
 *
 * <pre>
 * ArquivoCheck &lt;pastaLider&gt; &lt;pastaReplica&gt;... [falhas.txt] [--ref &lt;pasta&gt;] [--r &lt;R&gt;]
 * </pre>
 *
 * <ul>
 *   <li>{@code pastaReplica}: uma pasta {@code dados-<id>} ou uma pasta que contenha
 *   várias {@code dados-*} (e os {@code eventos-<id>.txt}).</li>
 *   <li>{@code falhas.txt}: linhas {@code <replica>;<instante>} (ISO-8601 ou epoch ms).</li>
 *   <li>{@code --ref}: cópia da pasta do líder tirada antes de a apagar (execução de
 *   referência). Sem ela, a referência são os eventos REGISTO de pastaLider.</li>
 *   <li>{@code --r}: R usado nas contagens (por omissão 3).</li>
 * </ul>
 */
public final class ArquivoCheck {
    private static final int JANELA = 9; // "texto com mais de 8 caracteres"

    private final Path lider;
    private final List<Replica> replicas;
    private final Path falhas;
    private final Path referencia;
    private final int r;
    private final StringBuilder out = new StringBuilder();

    private record Replica(String id, Path dados, Path eventos) {
    }

    private record Evento(Instant instante, String tipo, String detalhe) {
    }

    private ArquivoCheck(Path lider, List<Replica> replicas, Path falhas, Path referencia, int r) {
        this.lider = lider;
        this.replicas = replicas;
        this.falhas = falhas;
        this.referencia = referencia;
        this.r = r;
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]"
                    + " [--ref <pastaReferencia>] [--r <R>]");
            System.exit(2);
        }
        Path lider = Path.of(args[0]);
        List<Replica> replicas = new ArrayList<>();
        Path falhas = null;
        Path referencia = null;
        int r = 3;
        for (int i = 1; i < args.length; i++) {
            if (args[i].equals("--ref")) {
                referencia = Path.of(args[++i]);
            } else if (args[i].equals("--r")) {
                r = Integer.parseInt(args[++i]);
            } else if (Files.isRegularFile(Path.of(args[i]))) {
                falhas = Path.of(args[i]);
            } else {
                replicas.addAll(encontrarReplicas(Path.of(args[i])));
            }
        }
        System.out.print(new ArquivoCheck(lider, replicas, falhas, referencia, r).relatorio());
    }

    static List<Replica> encontrarReplicas(Path pasta) throws IOException {
        List<Replica> resultado = new ArrayList<>();
        String nome = pasta.getFileName().toString();
        if (nome.startsWith("dados-") && Files.isDirectory(pasta)) {
            String id = nome.substring("dados-".length());
            Path pai = pasta.toAbsolutePath().getParent();
            resultado.add(new Replica(id, pasta, pai.resolve("eventos-" + id + ".txt")));
            return resultado;
        }
        try (Stream<Path> filhos = Files.list(pasta)) {
            for (Path filho : filhos.sorted().toList()) {
                if (Files.isDirectory(filho) && filho.getFileName().toString().startsWith("dados-")) {
                    resultado.addAll(encontrarReplicas(filho));
                }
            }
        }
        return resultado;
    }

    /** Para testes: relatório sobre pastas já conhecidas. */
    static String relatorio(Path lider, List<Path> pastasReplicas, Path falhas, Path referencia,
                            int r) throws IOException {
        List<Replica> replicas = new ArrayList<>();
        for (Path pasta : pastasReplicas) {
            replicas.addAll(encontrarReplicas(pasta));
        }
        return new ArquivoCheck(lider, replicas, falhas, referencia, r).relatorio();
    }

    String relatorio() throws IOException {
        linha("=== ArquivoCheck ===");
        linha("Líder: " + lider.toAbsolutePath() + " · réplicas: "
                + replicas.stream().map(Replica::id).toList() + " · R = " + r);
        durabilidade();
        replicacao();
        ocupacao();
        reparacoes();
        zeroKnowledge();
        integridade();
        return out.toString();
    }

    // ------------------------------------------------------------------
    // 1. Durabilidade
    // ------------------------------------------------------------------

    private void durabilidade() throws IOException {
        titulo("1. Durabilidade");
        TreeSet<Long> finais = lsnsDe(lider.resolve("registos.log"));
        TreeSet<Long> ref;
        String origem;
        if (referencia != null && Files.exists(referencia.resolve("registos.log"))) {
            ref = lsnsDe(referencia.resolve("registos.log"));
            origem = referencia.resolve("registos.log").toString();
        } else {
            ref = new TreeSet<>();
            for (Evento e : eventosReferencia()) {
                if (e.tipo().equals("REGISTO")) {
                    ref.add(Long.parseLong(campo(e.detalhe(), "lsn")));
                }
            }
            origem = "eventos REGISTO";
        }
        linha("Referência (" + origem + "): " + ref.size() + " registos; registos.log final: "
                + finais.size());
        Map<String, long[]> selados = new HashMap<>();
        Set<String> duraveis = new HashSet<>();
        for (Evento e : todosEventos()) {
            if (e.tipo().equals("SELADO")) {
                selados.put(campo(e.detalhe(), "chunkId"), new long[] {
                        Long.parseLong(campo(e.detalhe(), "lsnDe")),
                        Long.parseLong(campo(e.detalhe(), "lsnAte"))});
            } else if (e.tipo().equals("DURAVEL")) {
                duraveis.add(e.detalhe().trim());
            }
        }
        List<Long> nuncaSelados = new ArrayList<>();
        List<Long> seladosSemDuravel = new ArrayList<>();
        List<Long> duraveisPerdidos = new ArrayList<>();
        for (long lsn : ref) {
            if (finais.contains(lsn)) {
                continue;
            }
            String chunk = null;
            for (Map.Entry<String, long[]> s : selados.entrySet()) {
                if (lsn >= s.getValue()[0] && lsn <= s.getValue()[1]) {
                    chunk = s.getKey();
                    break;
                }
            }
            if (chunk == null) {
                nuncaSelados.add(lsn);
            } else if (duraveis.contains(chunk)) {
                duraveisPerdidos.add(lsn);
            } else {
                seladosSemDuravel.add(lsn);
            }
        }
        int perdidos = nuncaSelados.size() + seladosSemDuravel.size() + duraveisPerdidos.size();
        linha("LSN em falta: " + perdidos);
        linha("  nunca selados (chunk aberto): " + nuncaSelados.size() + " " + intervalos(nuncaSelados));
        linha("  selados sem DURAVEL:          " + seladosSemDuravel.size() + " "
                + intervalos(seladosSemDuravel));
        linha("  DURÁVEIS PERDIDOS:            " + duraveisPerdidos.size() + " "
                + intervalos(duraveisPerdidos));
    }

    /** Eventos da referência (se houver) seguidos dos do líder final, por ordem temporal. */
    private List<Evento> todosEventos() {
        List<Evento> todos = new ArrayList<>();
        if (referencia != null) {
            todos.addAll(eventos(referencia.resolve("eventos-lider.txt")));
        }
        todos.addAll(eventos(lider.resolve("eventos-lider.txt")));
        todos.sort(java.util.Comparator.comparing(Evento::instante));
        return todos;
    }

    private List<Evento> eventosReferencia() throws IOException {
        Path base = referencia != null ? referencia : lider;
        return eventos(base.resolve("eventos-lider.txt"));
    }

    // ------------------------------------------------------------------
    // 2. Replicação final
    // ------------------------------------------------------------------

    private Map<String, List<String>> replicacao() throws IOException {
        titulo("2. Replicação final");
        Map<String, List<String>> validos = new TreeMap<>();
        Map<String, List<String>> corrompidos = new TreeMap<>();
        for (Replica replica : replicas) {
            Path chunks = replica.dados().resolve("chunks");
            if (!Files.isDirectory(chunks)) {
                continue;
            }
            try (Stream<Path> bins = Files.list(chunks)) {
                for (Path bin : bins.filter(p -> p.toString().endsWith(".bin")).toList()) {
                    String id = bin.getFileName().toString().replace(".bin", "");
                    boolean ok = Wire.sha256Hex(Files.readAllBytes(bin)).equals(id);
                    (ok ? validos : corrompidos).computeIfAbsent(id, k -> new ArrayList<>())
                            .add(replica.id());
                }
            }
        }
        Path catalogo = lider.resolve("catalogo.txt");
        if (!Files.exists(catalogo)) {
            linha("catalogo.txt não existe");
            return null;
        }
        long menos = 0;
        long exato = 0;
        long mais = 0;
        long divergentes = 0;
        Set<String> noCatalogo = new HashSet<>();
        for (String l : Files.readAllLines(catalogo, StandardCharsets.UTF_8)) {
            if (l.isBlank()) {
                continue;
            }
            String[] f = l.split(";", -1);
            noCatalogo.add(f[0]);
            Set<String> doCatalogo = f[4].isEmpty() ? Set.of() : Set.of(f[4].split(","));
            List<String> real = validos.getOrDefault(f[0], List.of());
            int n = real.size();
            if (n < r) {
                menos++;
            } else if (n == r) {
                exato++;
            } else {
                mais++;
            }
            boolean igual = doCatalogo.equals(new HashSet<>(real));
            if (!igual) {
                divergentes++;
            }
            linha("  " + f[0].substring(0, 12) + " LSN " + f[1] + "-" + f[2] + " " + f[5]
                    + " · catálogo " + new TreeSet<>(doCatalogo) + " · real " + new TreeSet<>(real)
                    + (corrompidos.containsKey(f[0]) ? " · corrompido em "
                    + corrompidos.get(f[0]) : "") + (igual ? "" : "  <-- diferente"));
        }
        linha("Chunks com <R: " + menos + " · =R: " + exato + " · >R: " + mais
                + " · catálogo ≠ réplicas: " + divergentes);
        Set<String> orfaos = new TreeSet<>(validos.keySet());
        orfaos.removeAll(noCatalogo);
        linha("Chunks nas réplicas fora do catálogo: " + orfaos.size());
        return validos;
    }

    // ------------------------------------------------------------------
    // 3. Ocupação
    // ------------------------------------------------------------------

    private void ocupacao() throws IOException {
        titulo("3. Ocupação");
        List<Double> percentagens = new ArrayList<>();
        for (Replica replica : replicas) {
            long usados = 0;
            Path chunks = replica.dados().resolve("chunks");
            if (Files.isDirectory(chunks)) {
                try (Stream<Path> bins = Files.list(chunks)) {
                    for (Path bin : bins.filter(p -> p.toString().endsWith(".bin")).toList()) {
                        usados += Files.size(bin);
                    }
                }
            }
            Path quotaFicheiro = replica.dados().resolve("quota.txt");
            long quota = Files.exists(quotaFicheiro)
                    ? Long.parseLong(Files.readString(quotaFicheiro).trim()) : -1;
            double pct = quota > 0 ? 100.0 * usados / quota : Double.NaN;
            if (quota > 0) {
                percentagens.add(pct);
            }
            long quotaEventos = eventos(replica.eventos()).stream()
                    .filter(e -> e.tipo().equals("QUOTA")).count();
            linha(String.format("  %-10s usados %,12d · quota %,12d · %6.2f %%%s · QUOTA recusados: %d",
                    replica.id(), usados, quota, pct, pct > 100 ? "  <-- acima da quota" : "",
                    quotaEventos));
        }
        double media = percentagens.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double variancia = percentagens.stream().mapToDouble(p -> (p - media) * (p - media))
                .average().orElse(0);
        linha(String.format("Média %.2f %% · desvio-padrão %.2f pontos percentuais", media,
                Math.sqrt(variancia)));
    }

    // ------------------------------------------------------------------
    // 4. Reparações
    // ------------------------------------------------------------------

    private void reparacoes() throws IOException {
        titulo("4. Reparações");
        if (falhas == null) {
            linha("(sem falhas.txt)");
            return;
        }
        List<Evento> eventos = todosEventos();
        List<String[]> linhas = new ArrayList<>();
        for (String l : Files.readAllLines(falhas, StandardCharsets.UTF_8)) {
            if (!l.isBlank() && !l.startsWith("#")) {
                linhas.add(l.trim().split(";", 2));
            }
        }
        for (int i = 0; i < linhas.size(); i++) {
            String replica = linhas.get(i)[0];
            Instant falha = instante(linhas.get(i)[1]);
            Instant limite = i + 1 < linhas.size() ? instante(linhas.get(i + 1)[1]) : Instant.MAX;
            Instant morta = eventos.stream()
                    .filter(e -> e.tipo().equals("ESTADO") && e.detalhe().startsWith(replica + " ")
                            && e.detalhe().endsWith("-> MORTA") && !e.instante().isBefore(falha))
                    .map(Evento::instante).findFirst().orElse(null);
            linha("Falha de " + replica + " em " + falha);
            if (morta == null) {
                linha("  nunca ficou MORTA");
                continue;
            }
            List<Evento> reps = eventos.stream()
                    .filter(e -> e.tipo().equals("REPARACAO") && !e.instante().isBefore(morta)
                            && e.instante().isBefore(limite))
                    .toList();
            Set<String> pares = new HashSet<>();
            Set<String> chunksReparados = new HashSet<>();
            for (Evento rep : reps) {
                String[] f = rep.detalhe().split(";");
                pares.add(f[0] + " " + f[2]);
                chunksReparados.add(f[0]);
            }
            Instant ultimoAck = eventos.stream()
                    .filter(e -> e.tipo().equals("ACK") && pares.contains(e.detalhe().trim())
                            && !e.instante().isBefore(morta) && e.instante().isBefore(limite))
                    .map(Evento::instante).max(Instant::compareTo).orElse(null);
            linha("  MORTA:            +" + segundos(falha, morta));
            linha("  1.ª REPARACAO:    " + (reps.isEmpty() ? "-" : "+" + segundos(falha,
                    reps.get(0).instante())));
            linha("  último ACK:       " + (ultimoAck == null ? "-" : "+" + segundos(falha, ultimoAck)));
            linha("  chunks reparados: " + chunksReparados.size()
                    + (ultimoAck != null && !reps.isEmpty() ? " · duração da reparação "
                    + segundos(reps.get(0).instante(), ultimoAck) : ""));
            long excesso = eventos.stream().filter(e -> e.tipo().equals("REMOVIDO")
                    && !e.instante().isBefore(morta) && e.instante().isBefore(limite)).count();
            linha("  cópias em excesso removidas depois: " + excesso);
        }
    }

    // ------------------------------------------------------------------
    // 5. Zero-knowledge
    // ------------------------------------------------------------------

    private void zeroKnowledge() throws IOException {
        titulo("5. Zero-knowledge");
        List<byte[]> segredos = new ArrayList<>();
        for (Path log : List.of(lider.resolve("registos.log"),
                referencia == null ? lider.resolve("registos.log") : referencia.resolve("registos.log"))) {
            if (Files.exists(log)) {
                for (String l : Files.readAllLines(log, StandardCharsets.UTF_8)) {
                    String[] f = l.split(";", 5);
                    if (f.length == 5) {
                        byte[] texto = Base64.getDecoder().decode(f[4]);
                        if (texto.length >= JANELA) {
                            segredos.add(texto);
                        }
                    }
                }
            }
        }
        Path chave = lider.resolve("master.key");
        if (Files.exists(chave)) {
            segredos.add(Files.readAllBytes(chave));
        }
        // Índice das janelas de 9 bytes (a chave do mapa são os primeiros 8 bytes).
        Map<Long, List<byte[]>> janelas = new HashMap<>();
        for (byte[] s : segredos) {
            for (int i = 0; i + JANELA <= s.length; i++) {
                janelas.computeIfAbsent(prefixo(s, i), k -> new ArrayList<>())
                        .add(Arrays.copyOfRange(s, i, i + JANELA));
            }
        }
        long ficheiros = 0;
        long ocorrencias = 0;
        List<String> exemplos = new ArrayList<>();
        for (Replica replica : replicas) {
            try (Stream<Path> todos = Files.walk(replica.dados())) {
                for (Path p : todos.filter(Files::isRegularFile).toList()) {
                    ficheiros++;
                    if (p.getFileName().toString().equals("catalogo.txt")
                            || p.getFileName().toString().equals("master.key")) {
                        ocorrencias++;
                        exemplos.add(p.toString());
                        continue;
                    }
                    byte[] bytes = Files.readAllBytes(p);
                    for (int i = 0; i + JANELA <= bytes.length; i++) {
                        List<byte[]> candidatos = janelas.get(prefixo(bytes, i));
                        if (candidatos == null) {
                            continue;
                        }
                        byte[] janela = Arrays.copyOfRange(bytes, i, i + JANELA);
                        if (candidatos.stream().anyMatch(c -> Arrays.equals(c, janela))) {
                            ocorrencias++;
                            if (exemplos.size() < 5) {
                                exemplos.add(p + " @" + i);
                            }
                        }
                    }
                }
            }
        }
        linha("Ficheiros analisados: " + ficheiros + " · textos de referência: " + segredos.size()
                + " · ocorrências de texto em claro: " + ocorrencias);
        exemplos.forEach(e -> linha("  " + e));
    }

    private static long prefixo(byte[] b, int i) {
        long v = 0;
        for (int k = 0; k < 8; k++) {
            v = (v << 8) | (b[i + k] & 0xFF);
        }
        return v;
    }

    // ------------------------------------------------------------------
    // 6. Integridade
    // ------------------------------------------------------------------

    private void integridade() throws IOException {
        titulo("6. Integridade");
        Map<String, Map<String, Integer>> porReplica = new TreeMap<>();
        Map<String, Instant> primeiro = new LinkedHashMap<>();
        for (Evento e : todosEventos()) {
            if (!Set.of("INTEGRIDADE", "POSSE_FALHOU", "POSSE_OK", "INVENTARIO-FALTA",
                    "POSSE_INCONCLUSIVO").contains(e.tipo())) {
                continue;
            }
            String[] f = e.detalhe().split(";");
            String replica = f.length > 1 ? f[1] : "?";
            porReplica.computeIfAbsent(replica, k -> new TreeMap<>()).merge(e.tipo(), 1, Integer::sum);
            primeiro.putIfAbsent(e.tipo() + " " + replica, e.instante());
        }
        if (porReplica.isEmpty()) {
            linha("(sem eventos de integridade)");
        }
        // Falha 6: o mesmo nonce em chunks diferentes (lido dos .hdr das réplicas).
        Map<String, Set<String>> porNonce = new HashMap<>();
        for (Replica replica : replicas) {
            Path chunks = replica.dados().resolve("chunks");
            if (!Files.isDirectory(chunks)) {
                continue;
            }
            try (Stream<Path> hdrs = Files.list(chunks)) {
                for (Path hdr : hdrs.filter(p -> p.toString().endsWith(".hdr")).toList()) {
                    String[] f = Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";");
                    if (f.length == 3) {
                        porNonce.computeIfAbsent(f[2], k -> new HashSet<>())
                                .add(hdr.getFileName().toString());
                    }
                }
            }
        }
        long repetidos = porNonce.values().stream().filter(c -> c.size() > 1).count();
        linha("Nonces repetidos entre chunks diferentes (.hdr): " + repetidos);
        porReplica.forEach((replica, contagens) -> linha("  " + replica + ": " + contagens));
        primeiro.forEach((chave, quando) -> linha("  primeiro " + chave + " em " + quando));
    }

    // ------------------------------------------------------------------
    // Utilitários
    // ------------------------------------------------------------------

    private static TreeSet<Long> lsnsDe(Path log) throws IOException {
        TreeSet<Long> lsns = new TreeSet<>();
        if (Files.exists(log)) {
            for (String l : Files.readAllLines(log, StandardCharsets.UTF_8)) {
                if (!l.isBlank()) {
                    lsns.add(Long.parseLong(l.substring(0, l.indexOf(';'))));
                }
            }
        }
        return lsns;
    }

    private static List<Evento> eventos(Path ficheiro) {
        if (ficheiro == null || !Files.exists(ficheiro)) {
            return List.of();
        }
        try {
            List<Evento> resultado = new ArrayList<>();
            for (String l : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                String[] f = l.split(";", 3);
                if (f.length >= 2) {
                    try {
                        resultado.add(new Evento(Instant.parse(f[0]), f[1], f.length == 3 ? f[2] : ""));
                    } catch (RuntimeException ignored) {
                        // linha incompleta (ex.: processo morto a meio da escrita)
                    }
                }
            }
            return resultado;
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
    }

    private static String campo(String detalhe, String nome) {
        for (String parte : detalhe.split(",")) {
            if (parte.startsWith(nome + "=")) {
                return parte.substring(nome.length() + 1);
            }
        }
        throw new IllegalArgumentException("Campo " + nome + " em falta: " + detalhe);
    }

    private static Instant instante(String texto) {
        String t = texto.trim();
        return t.chars().allMatch(Character::isDigit) ? Instant.ofEpochMilli(Long.parseLong(t))
                : Instant.parse(t);
    }

    private static String segundos(Instant de, Instant ate) {
        return String.format("%.1f s", Duration.between(de, ate).toMillis() / 1000.0);
    }

    static String intervalos(List<Long> lsns) {
        if (lsns.isEmpty()) {
            return "";
        }
        List<String> partes = new ArrayList<>();
        long inicio = lsns.get(0);
        long anterior = inicio;
        for (int i = 1; i <= lsns.size(); i++) {
            if (i == lsns.size() || lsns.get(i) != anterior + 1) {
                partes.add(inicio == anterior ? Long.toString(inicio) : inicio + "-" + anterior);
                if (i < lsns.size()) {
                    inicio = lsns.get(i);
                }
            }
            if (i < lsns.size()) {
                anterior = lsns.get(i);
            }
        }
        return "[" + String.join(", ", partes) + "]";
    }

    private void titulo(String texto) {
        out.append(System.lineSeparator()).append("--- ").append(texto).append(" ---")
                .append(System.lineSeparator());
    }

    private void linha(String texto) {
        out.append(texto).append(System.lineSeparator());
    }
}
