package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CatalogManifestoTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void manifestoReconstroiOCatalogoECifraComChunkCrypto() {
        Catalog catalog = new Catalog(temporaryDirectory.resolve("catalogo.txt"));
        catalog.adicionar(new Catalog.Entry("a".repeat(64), 0, 9, 4112, List.of(), "SELADO"));
        catalog.adicionar(new Catalog.Entry("b".repeat(64), 10, 19, 4112, List.of(), "SELADO"));
        catalog.confirmar("a".repeat(64), "A");
        catalog.confirmar("a".repeat(64), "B");

        byte[] texto = catalog.paraManifesto(4);
        assertEquals(0, texto.length % Wire.PAD_BYTES);
        byte[] chave = new byte[32];
        new SecureRandom().nextBytes(chave);
        ChunkCrypto.SealedData selado = ChunkCrypto.seal(chave, texto);
        assertEquals(Wire.sha256Hex(selado.ciphertext()), selado.chunkId());

        Catalog novo = new Catalog(temporaryDirectory.resolve("outro.txt"));
        assertEquals(4, novo.deManifesto(ChunkCrypto.open(chave, selado)));
        assertEquals(catalog.entradas(), novo.entradas());
        assertEquals("DURAVEL", new Catalog(temporaryDirectory.resolve("outro.txt"))
                .get("a".repeat(64)).state());
        assertThrows(IllegalArgumentException.class,
                () -> Catalog.lerManifesto(new byte[Wire.PAD_BYTES]));
    }

    @Test
    void metodosDoReconciliador() {
        Catalog catalog = new Catalog(temporaryDirectory.resolve("catalogo.txt"));
        String c1 = "1".repeat(64);
        String c2 = "2".repeat(64);
        catalog.adicionar(new Catalog.Entry(c1, 0, 9, 4112, List.of(), "SELADO"));
        catalog.adicionar(new Catalog.Entry(c2, 10, 19, 4112, List.of(), "SELADO"));
        long antes = catalog.modificacoes();
        catalog.adicionarReplica(c1, "A");
        catalog.adicionarReplica(c1, "B");
        assertEquals("DURAVEL", catalog.get(c1).state());
        assertTrue(catalog.removerReplica(c1, "A"));
        assertEquals("DURAVEL", catalog.get(c1).state(), "DURAVEL é monótono");
        assertTrue(catalog.modificacoes() > antes);

        assertEquals(List.of(c1, c2), catalog.chunksEntre(5, 12).stream()
                .map(Catalog.Entry::chunkId).toList());
        assertEquals(List.of(c2), catalog.chunksEntre(10, 10).stream()
                .map(Catalog.Entry::chunkId).toList());
        assertEquals(19, catalog.ultimoLsn());

        ReplicaRegistry registry = new ReplicaRegistry();
        registry.onHeartbeat("B", 0, 1_000_000, System.currentTimeMillis());
        catalog.adicionarReplica(c1, "Z");
        assertEquals(List.of("B"), catalog.copiasNaoMortas(c1, registry));
    }
}
