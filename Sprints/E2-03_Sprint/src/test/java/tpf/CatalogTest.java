package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CatalogTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void copiesSetDurabilityAndSurviveAtomicCatalogRewrite() throws Exception {
        Path catalogPath = temporaryDirectory.resolve("catalogo.txt");
        String chunkId = "a".repeat(64);
        Catalog catalog = new Catalog(catalogPath);
        catalog.adicionar(new Catalog.Entry(chunkId, 2, 4, 4096, List.of(), "SELADO"));

        catalog.confirmar(chunkId, "replica-one");
        assertEquals("SELADO", catalog.get(chunkId).state());
        catalog.confirmar(chunkId, "replica-two");

        assertEquals("DURAVEL", catalog.get(chunkId).state());
        assertEquals(List.of("replica-one", "replica-two"), catalog.copias(chunkId));
        assertEquals(1, Files.readAllLines(catalogPath).size());

        Catalog restarted = new Catalog(catalogPath);
        assertEquals("DURAVEL", restarted.get(chunkId).state());
        assertEquals(List.of("replica-one", "replica-two"), restarted.copias(chunkId));
    }
}
