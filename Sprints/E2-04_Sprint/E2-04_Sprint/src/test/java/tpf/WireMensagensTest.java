package tpf;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WireMensagensTest {
    private static final String ID = "a".repeat(64);
    private static final String HASH = "b".repeat(64);

    @Test
    void mensagensFazemIdaEVolta() {
        assertEquals("FETCH;p1;" + ID, Wire.Fetch.decode("FETCH;p1;" + ID).encode());
        assertEquals("DELETE;" + ID, Wire.Delete.decode("DELETE;" + ID).encode());
        assertEquals("MANIFESTO?;p2", Wire.ManifestoPedido.decode("MANIFESTO?;p2").encode());
        assertEquals("INVENTARIO?;p3", Wire.InventarioPedido.decode("INVENTARIO?;p3").encode());
        assertEquals("POSSE;r1;p4;" + HASH, Wire.Posse.decode("POSSE;r1;p4;" + HASH).encode());

        Wire.Inventario inventario = new Wire.Inventario("r1", "0", List.of(ID, HASH));
        assertEquals("INVENTARIO;r1;0;2;" + ID + "," + HASH, inventario.encode());
        assertEquals(inventario.chunkIds(), Wire.Inventario.decode(inventario.encode()).chunkIds());
        assertEquals(List.of(), Wire.Inventario.decode("INVENTARIO;r1;0;0;").chunkIds());

        Wire.Data data = new Wire.Data("r1", "p5", ID, 1, new byte[32], new byte[12],
                new byte[] {1, 2, 3});
        Wire.Data lida = Wire.Data.decode(data.encode());
        assertArrayEquals(new byte[] {1, 2, 3}, lida.dados());
        assertEquals("r1", lida.replica());

        Wire.PosseDesafio desafio = new Wire.PosseDesafio("p6", ID, 10, 1024, new byte[] {9});
        Wire.PosseDesafio desafioLido = Wire.PosseDesafio.decode(desafio.encode());
        assertEquals(1024, desafioLido.comprimento());
        assertArrayEquals(new byte[] {9}, desafioLido.nonce());

        Wire.Manifesto manifesto = new Wire.Manifesto(7, ID, 1, new byte[32], new byte[12],
                new byte[] {4});
        assertEquals(7, Wire.Manifesto.decode(manifesto.encode()).versao());
    }

    @Test
    void mensagensInvalidasSaoRecusadas() {
        assertThrows(IllegalArgumentException.class, () -> Wire.Fetch.decode("FETCH;p1"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Fetch.decode("FETCH;p1;xyz"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Delete.decode("STORE;" + ID));
        assertThrows(IllegalArgumentException.class,
                () -> Wire.Inventario.decode("INVENTARIO;r1;0;3;" + ID));
        assertThrows(IllegalArgumentException.class,
                () -> Wire.Posse.decode("POSSE;r;1;p;" + HASH));
    }

    @Test
    void rDinamicoRespeitaWMin() {
        try {
            Wire.setR(5);
            assertEquals(3, Wire.ackNecessarios());
            Wire.setR(3);
            assertEquals(2, Wire.ackNecessarios());
            assertThrows(IllegalArgumentException.class, () -> Wire.setR(Wire.W_MIN - 1));
        } finally {
            Wire.setR(Wire.R);
        }
    }
}
