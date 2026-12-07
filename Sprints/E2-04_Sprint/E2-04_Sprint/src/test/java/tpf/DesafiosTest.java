package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DesafiosTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void desafiosSaoPreCalculadosPersistidosENaoSeRepetem() throws Exception {
        byte[] bin = new byte[4112];
        new SecureRandom().nextBytes(bin);
        String chunkId = Wire.sha256Hex(bin);
        Path ficheiro = temporaryDirectory.resolve("desafios.txt");
        Desafios desafios = new Desafios(ficheiro);
        desafios.gerar(chunkId, bin);
        assertEquals(Wire.DESAFIOS_POR_CHUNK, Files.readAllLines(ficheiro).size());

        Desafios reaberto = new Desafios(ficheiro);
        Set<String> nonces = new HashSet<>();
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            Desafios.Desafio d = reaberto.consumir(chunkId).orElseThrow();
            assertEquals(Wire.DESAFIO_BYTES, d.comprimento());
            byte[] fatia = Arrays.copyOfRange(bin, d.inicio(), d.inicio() + d.comprimento());
            assertEquals(d.esperado(), Wire.sha256Hex(d.nonce(), fatia));
            assertTrue(nonces.add(Arrays.toString(d.nonce())));
        }
        assertTrue(reaberto.consumir(chunkId).isEmpty(), "um desafio nunca é reutilizado");
        assertEquals(0, Files.readAllLines(ficheiro).size());
    }

    @Test
    void pedidosDescartamRespostasDeOutraReplicaOuAtrasadas() throws Exception {
        Pedidos pedidos = new Pedidos();
        String pedido = pedidos.novo();
        var futuro = pedidos.esperar(pedido, "A", String.class, 1_000);
        assertTrue(!pedidos.entregar(pedido, "B", "de B"), "réplica errada");
        assertTrue(pedidos.entregar(pedido, "A", "de A"));
        assertEquals("de A", futuro.get());
        Thread.sleep(20);
        assertTrue(!pedidos.entregar(pedido, "A", "atrasada"), "já respondido");
        assertTrue(!pedidos.entregar("p-inexistente", "A", "x"));
    }
}
