package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Objects;

/**
 * Versão do manifesto: inteiro crescente persistido pelo líder em
 * {@code manifesto-versao.txt} (escrita atómica antes de a versão ser usada).
 */
public final class VersaoManifesto {
    private final Path path;
    private long atual;

    public VersaoManifesto(Path path) {
        this.path = Objects.requireNonNull(path, "path");
        try {
            this.atual = Files.exists(path)
                    ? Long.parseLong(Files.readString(path, StandardCharsets.UTF_8).trim()) : 0;
        } catch (IOException | NumberFormatException exception) {
            throw new IllegalStateException("Não foi possível ler " + path, exception);
        }
    }

    public synchronized long atual() {
        return atual;
    }

    /** Reserva e persiste a versão seguinte. */
    public synchronized long proxima() {
        gravar(atual + 1);
        return atual;
    }

    /**
     * Depois de uma recuperação total: a versão seguinte tem de ser superior à
     * mais alta recuperada, senão as réplicas rejeitariam os manifestos novos.
     */
    public synchronized void garantirAcimaDe(long versao) {
        if (versao > atual) {
            gravar(versao);
        }
    }

    private void gravar(long versao) {
        Path absolute = path.toAbsolutePath();
        Path temporary = absolute.resolveSibling(absolute.getFileName() + ".tmp");
        try {
            Files.writeString(temporary, Long.toString(versao), StandardCharsets.UTF_8);
            Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            atual = versao;
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível gravar " + path, exception);
        }
    }
}
