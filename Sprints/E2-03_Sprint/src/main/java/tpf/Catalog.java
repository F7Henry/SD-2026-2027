package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Persistent leader-side index of sealed chunks and their confirmed copies.
 */
public final class Catalog {
    private final Path path;
    private final Map<String, Entry> entries = new LinkedHashMap<>();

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

    public synchronized boolean confirmar(String chunkId, String replicaId) {
        Entry current = required(chunkId);
        if (current.replicas().contains(replicaId)) {
            return false;
        }
        List<String> replicas = new ArrayList<>(current.replicas());
        replicas.add(replicaId);
        int requiredAcks = Math.max(Wire.W_MIN, Wire.R / 2 + 1);
        String state = replicas.size() >= requiredAcks ? "DURAVEL" : "SELADO";
        entries.put(chunkId, current.with(replicas, state));
        try {
            gravarAtomico();
        } catch (RuntimeException exception) {
            entries.put(chunkId, current);
            throw exception;
        }
        return true;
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

    public synchronized long count(String state) {
        return entries.values().stream().filter(entry -> entry.state().equals(state)).count();
    }

    public synchronized long subreplicados() {
        return entries.values().stream().filter(entry -> entry.replicas().size() < Wire.R).count();
    }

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
                output.append(entry.chunkId()).append(';')
                        .append(entry.lsnDe()).append(';')
                        .append(entry.lsnAte()).append(';')
                        .append(entry.tamanho()).append(';')
                        .append(String.join(",", entry.replicas())).append(';')
                        .append(entry.state()).append(System.lineSeparator());
            }
            Files.writeString(temporary, output, StandardCharsets.UTF_8);
            Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível gravar atomicamente " + path,
                    exception);
        }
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
                String[] fields = line.split(";", -1);
                if (fields.length != 6) {
                    throw new IllegalStateException("Linha inválida em catalogo.txt: " + line);
                }
                List<String> replicas = fields[4].isEmpty()
                        ? List.of() : List.of(fields[4].split(",", -1));
                Entry entry = new Entry(fields[0], Long.parseLong(fields[1]),
                        Long.parseLong(fields[2]), Long.parseLong(fields[3]),
                        replicas, fields[5]);
                if (entries.putIfAbsent(entry.chunkId(), entry) != null) {
                    throw new IllegalStateException("Chunk duplicado em catalogo.txt: "
                            + entry.chunkId());
                }
            }
        } catch (IOException | NumberFormatException exception) {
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

        private Entry with(List<String> newReplicas, String newState) {
            return new Entry(chunkId, lsnDe, lsnAte, tamanho, newReplicas, newState);
        }
    }
}
