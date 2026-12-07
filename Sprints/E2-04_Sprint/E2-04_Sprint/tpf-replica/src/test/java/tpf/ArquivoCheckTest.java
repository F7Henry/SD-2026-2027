package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Ensaio completo (falha de réplica + perda do líder) analisado pelo ArquivoCheck. */
class ArquivoCheckTest {
    private static final long QUOTA = 8L * 1024 * 1024;

    @TempDir
    Path temporaryDirectory;

    @Test
    void relatorioComAsSeisSeccoes() throws Exception {
        try (Cluster cluster = new Cluster(temporaryDirectory)) {
            cluster.arrancarLider();
            for (String id : List.of("A", "B", "C", "D")) {
                cluster.ligar(id, QUOTA);
            }
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 4,
                    20_000, "4 VIVA");
            for (int i = 0; i < 90; i++) {
                cluster.lider.registar("teste", "comando", "registo-de-teste-numero-" + i);
                if ((i + 1) % 15 == 0) {
                    cluster.lider.selarAgora();
                }
            }
            Cluster.esperar(cluster::consistente, 20_000, "consistente");

            Path falhas = temporaryDirectory.resolve("falhas.txt");
            Files.writeString(falhas, "A;" + Instant.now() + "\n");
            cluster.matar("A");
            Cluster.esperar(() -> cluster.lider.catalog().entradas().stream()
                    .noneMatch(e -> e.replicas().contains("A")), 20_000, "reparado");
            Cluster.esperar(() -> cluster.lider.catalog().entradas().stream()
                    .allMatch(e -> e.replicas().size() == 3), 20_000, "3 cópias");

            for (int i = 90; i < 95; i++) {
                cluster.lider.registar("teste", "comando", "registo-de-teste-numero-" + i);
            }
            cluster.matarLider();
            Path referencia = temporaryDirectory.resolve("lider-ref");
            copiar(cluster.pastaLider, referencia);
            cluster.apagarDiscoLider();
            Thread arranque = cluster.arrancarLiderEmFundo();
            Thread.sleep(200);
            cluster.ligar("A", QUOTA);
            arranque.join(40_000);
            Cluster.esperar(cluster::consistente, 20_000, "consistente no fim");

            String relatorio = ArquivoCheck.relatorio(cluster.pastaLider,
                    List.of(temporaryDirectory), falhas, referencia, 3);
            System.out.println(relatorio);
            for (String seccao : List.of("1. Durabilidade", "2. Replicação final", "3. Ocupação",
                    "4. Reparações", "5. Zero-knowledge", "6. Integridade")) {
                assertTrue(relatorio.contains(seccao), seccao);
            }
            assertTrue(relatorio.contains("DURÁVEIS PERDIDOS:            0"), "0 duráveis perdidos");
            assertTrue(relatorio.contains("nunca selados (chunk aberto): 5 [90-94]"));
            assertTrue(relatorio.contains("ocorrências de texto em claro: 0"));
            assertTrue(relatorio.contains("<R: 0 · =R: 6 · >R: 0"));
        }
    }

    private static void copiar(Path de, Path para) throws Exception {
        try (Stream<Path> todos = Files.walk(de)) {
            for (Path p : todos.sorted(Comparator.naturalOrder()).toList()) {
                Path destino = para.resolve(de.relativize(p).toString());
                if (Files.isDirectory(p)) {
                    Files.createDirectories(destino);
                } else {
                    Files.copy(p, destino);
                }
            }
        }
    }
}
