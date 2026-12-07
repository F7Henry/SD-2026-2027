package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Desafios de posse pré-calculados pelo líder no momento da selagem, quando ainda
 * tem os bytes cifrados. Cada desafio cobre um intervalo aleatório de
 * DESAFIO_BYTES e um nonce aleatório; o valor esperado é SHA-256(nonce || bytes).
 *
 * <p>Ficheiro {@code desafios.txt}, uma linha por desafio por usar:
 * {@code chunkId;inicio;comprimento;nonce;esperado}. Um desafio usado é retirado
 * do ficheiro (reescrita atómica) e nunca é repetido.</p>
 */
public final class Desafios {
    private static final int NONCE_BYTES = 16;

    private final Path path;
    private final SecureRandom random = new SecureRandom();
    private final Map<String, List<Desafio>> porChunk = new LinkedHashMap<>();

    public Desafios(Path path) {
        this.path = Objects.requireNonNull(path, "path");
        carregar();
    }

    /** Gera DESAFIOS_POR_CHUNK desafios para um chunk acabado de selar. */
    public synchronized void gerar(String chunkId, byte[] ciphertext) {
        if (ciphertext.length == 0) {
            return;
        }
        List<Desafio> lista = porChunk.computeIfAbsent(chunkId, ignored -> new ArrayList<>());
        lista.clear();
        int comprimento = Math.min(Wire.DESAFIO_BYTES, ciphertext.length);
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = random.nextInt(ciphertext.length - comprimento + 1);
            byte[] nonce = new byte[NONCE_BYTES];
            random.nextBytes(nonce);
            byte[] fatia = java.util.Arrays.copyOfRange(ciphertext, inicio, inicio + comprimento);
            lista.add(new Desafio(chunkId, inicio, comprimento, nonce,
                    Wire.sha256Hex(nonce, fatia)));
        }
        gravar();
    }

    /** Retira e devolve um desafio ainda não usado deste chunk. */
    public synchronized Optional<Desafio> consumir(String chunkId) {
        List<Desafio> lista = porChunk.get(chunkId);
        if (lista == null || lista.isEmpty()) {
            return Optional.empty();
        }
        Desafio desafio = lista.remove(0);
        if (lista.isEmpty()) {
            porChunk.remove(chunkId);
        }
        gravar();
        return Optional.of(desafio);
    }

    public synchronized Set<String> chunksComDesafios() {
        return Set.copyOf(porChunk.keySet());
    }

    public synchronized int restantes(String chunkId) {
        List<Desafio> lista = porChunk.get(chunkId);
        return lista == null ? 0 : lista.size();
    }

    private void gravar() {
        Path absolute = path.toAbsolutePath();
        Path temporary = absolute.resolveSibling(absolute.getFileName() + ".tmp");
        StringBuilder texto = new StringBuilder();
        for (List<Desafio> lista : porChunk.values()) {
            for (Desafio d : lista) {
                texto.append(d.chunkId()).append(';').append(d.inicio()).append(';')
                        .append(d.comprimento()).append(';')
                        .append(Base64.getEncoder().encodeToString(d.nonce())).append(';')
                        .append(d.esperado()).append(System.lineSeparator());
            }
        }
        try {
            Files.writeString(temporary, texto, StandardCharsets.UTF_8);
            Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível gravar " + path, exception);
        }
    }

    private void carregar() {
        if (!Files.exists(path)) {
            return;
        }
        try {
            for (String linha : Files.readAllLines(path, StandardCharsets.UTF_8)) {
                if (linha.isBlank()) {
                    continue;
                }
                String[] f = linha.split(";", -1);
                if (f.length != 5) {
                    throw new IllegalStateException("Linha inválida em desafios.txt: " + linha);
                }
                porChunk.computeIfAbsent(f[0], ignored -> new ArrayList<>())
                        .add(new Desafio(f[0], Integer.parseInt(f[1]), Integer.parseInt(f[2]),
                                Base64.getDecoder().decode(f[3]), f[4]));
            }
        } catch (IOException | IllegalArgumentException exception) {
            throw new IllegalStateException("Não foi possível ler " + path, exception);
        }
    }

    public record Desafio(String chunkId, int inicio, int comprimento, byte[] nonce,
                          String esperado) {
    }
}
