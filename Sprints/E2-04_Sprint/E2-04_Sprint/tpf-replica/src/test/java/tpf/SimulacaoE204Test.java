package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cenários do E2-04 numa simulação em memória (ver {@link Cluster}). Os tempos
 * são reduzidos pelas propriedades -Dtpf.* definidas em tpf-replica/build.gradle.
 */
class SimulacaoE204Test {
    private static final long QUOTA = 10L * 1024 * 1024;
    private static final long ESPERA = 20_000;

    @TempDir
    Path temporaryDirectory;

    /** Escreve n registos e sela, um chunk por cada {@code porChunk} registos. */
    private static void escrever(Cluster cluster, int primeiro, int n, int porChunk) {
        for (int i = 0; i < n; i++) {
            cluster.lider.registar("teste", "comando", "registo-de-teste-numero-" + (primeiro + i));
            if ((i + 1) % porChunk == 0) {
                cluster.lider.selarAgora();
            }
        }
        cluster.lider.selarAgora();
    }

    private static boolean todosDuraveisComR(Cluster cluster) {
        List<Catalog.Entry> entradas = cluster.lider.catalog().entradas();
        return !entradas.isEmpty() && entradas.stream().allMatch(e ->
                e.state().equals("DURAVEL") && e.replicas().size() == Wire.r());
    }

    /**
     * Figura 4 / ensaio 11(a): 90 registos, A falha, reparação, mais 5 registos,
     * disco do líder apagado, recuperação total com A de volta com um manifesto
     * antigo. Esperado: RECUPERADO dos 90, manifesto antigo de A ignorado, DELETE
     * do excesso e os 5 últimos perdidos (estavam no chunk aberto).
     */
    @Test
    void figura4ReparacaoRecuperacaoTotalEExcesso() throws Exception {
        try (Cluster cluster = new Cluster(temporaryDirectory)) {
            cluster.arrancarLider();
            for (String id : List.of("A", "B", "C", "D")) {
                cluster.ligar(id, QUOTA);
            }
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 4,
                    ESPERA, "4 réplicas VIVA");

            escrever(cluster, 0, 90, 30);
            Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "chunks DURAVEL com 3 cópias");
            Cluster.esperar(cluster::consistente, ESPERA, "réplicas consistentes");
            int chunks = cluster.lider.catalog().entradas().size();
            assertEquals(3, chunks);
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .allMatch(s -> s.versaoManifesto() > 0), ESPERA, "manifesto em todas");

            // A falha (kill -9): VIVA -> SUSPEITA -> MORTA, depois reparação.
            Path manifestoA = temporaryDirectory.resolve("dados-A").resolve("manifesto.bin");
            cluster.matar("A");
            long versaoA = Wire.Manifesto.decode(Files.readString(manifestoA).trim()).versao();
            Cluster.esperar(() -> cluster.lider.registry().estado("A")
                    == ReplicaRegistry.State.MORTA, ESPERA, "A MORTA");
            Cluster.esperar(() -> cluster.lider.catalog().entradas().stream().allMatch(e ->
                    !e.replicas().contains("A") && e.replicas().size() == 3), ESPERA,
                    "reparação para B, C, D");
            boolean aTinhaChunks = !cluster.eventosLider("COPIA-PERDIDA").isEmpty();
            if (aTinhaChunks) {
                assertFalse(cluster.eventosLider("REPARACAO").isEmpty(), "REPARACAO registada");
            }
            assertTrue(cluster.eventosLider("REPARACAO").isEmpty() || aTinhaChunks);
            // Um manifesto novo chega às réplicas vivas (versão maior do que a de A).
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> !s.id().equals("A"))
                    .allMatch(s -> s.versaoManifesto() > versaoA), ESPERA, "manifesto novo");

            // Mais 5 registos que ficam no chunk aberto; o líder morre antes de selar.
            for (int i = 90; i < 95; i++) {
                cluster.lider.registar("teste", "comando", "registo-de-teste-numero-" + i);
            }
            cluster.matarLider();
            cluster.apagarDiscoLider();

            // Novo líder só com master.key (e replicas.txt). A regressa durante a janela.
            Thread arranque = cluster.arrancarLiderEmFundo();
            Thread.sleep(200);
            cluster.ligar("A", QUOTA);
            arranque.join(ESPERA * 2);
            assertFalse(arranque.isAlive(), "recuperação terminou");

            List<String> recuperado = cluster.eventosLider("RECUPERADO");
            assertEquals(1, recuperado.size());
            assertTrue(recuperado.get(0).endsWith(";RECUPERADO;0;89;90"), recuperado.get(0));
            assertEquals(90, cluster.lider.registoStore().lerTodos().size());
            assertEquals(90, cluster.lider.registoStore().proximoLsn(), "retoma no LSN seguinte");
            assertTrue(cluster.eventosLider("MANIFESTO-IGNORADO").stream()
                    .anyMatch(l -> l.contains(";A;v" + versaoA + ";")), "manifesto antigo de A ignorado");

            // A volta a contar → excesso → DELETE nas réplicas com menos espaço livre.
            if (aTinhaChunks) {
                Cluster.esperar(() -> !cluster.eventosLider("EXCESSO").isEmpty(), ESPERA, "EXCESSO");
                Cluster.esperar(() -> !cluster.eventosLider("REMOVIDO").isEmpty(), ESPERA,
                        "REMOVIDO");
            }
            Cluster.esperar(cluster::consistente, ESPERA, "R cópias exatas após o regresso de A");

            // O LSN seguinte é 90: os registos 90-94 (do chunk aberto) perderam-se.
            assertEquals(90, cluster.lider.registar("teste", "comando", "depois").lsn());
            assertEquals(chunks, cluster.lider.catalog().entradas().size());
        }
    }

    /**
     * /recuperar lê só das réplicas: com selados/ apagado e duas cópias
     * corrompidas, contorna-as (INTEGRIDADE), devolve exatamente o intervalo e as
     * cópias corrompidas são repostas automaticamente (por FETCH).
     */
    @Test
    void recuperacaoParcialContornaCopiasCorrompidasEReparaAs() throws Exception {
        try (Cluster cluster = new Cluster(temporaryDirectory)) {
            cluster.arrancarLider();
            for (String id : List.of("A", "B", "C")) {
                cluster.ligar(id, QUOTA);
            }
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 3,
                    ESPERA, "3 réplicas VIVA");
            escrever(cluster, 0, 40, 20);
            Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "DURAVEL");
            Cluster.esperar(cluster::consistente, ESPERA, "consistente");

            // Prova de que não se lê selados/: apagar a pasta.
            apagar(cluster.pastaLider.resolve("selados"));

            // Corromper o primeiro chunk em A e B; C passa a ser a fonte mais lenta.
            Catalog.Entry primeiro = cluster.lider.catalog().chunksEntre(0, 0).get(0);
            for (String id : List.of("A", "B")) {
                Path bin = cluster.chunks(id).resolve(primeiro.chunkId() + ".bin");
                byte[] bytes = Files.readAllBytes(bin);
                bytes[100] ^= 0x01;
                Files.write(bin, bytes);
            }
            cluster.lider.monitor().registarResposta("C", 1_000_000);
            cluster.lider.monitor().registarResposta("A", 1);
            cluster.lider.monitor().registarResposta("B", 1);

            Recovery.Resultado resultado = cluster.lider.recuperar(5, 30);
            assertEquals(26, resultado.registos().size());
            for (int i = 0; i < 26; i++) {
                assertEquals(5 + i, resultado.registos().get(i).lsn());
                assertEquals("registo-de-teste-numero-" + (5 + i),
                        resultado.registos().get(i).texto());
            }
            assertEquals(2, resultado.falhasIntegridade().size(), resultado.falhasIntegridade().toString());
            assertTrue(resultado.replicasUsadas().contains("C"));
            assertEquals(2, cluster.eventosLider("INTEGRIDADE").size());

            // As duas cópias são retiradas e repostas a partir de C (FETCH).
            Cluster.esperar(cluster::consistente, ESPERA, "cópias corrompidas repostas");
            assertTrue(cluster.eventosLider("REPARACAO").stream()
                    .anyMatch(l -> l.contains(primeiro.chunkId() + ";C;")), "reparação com origem C");

            // Intervalo fora do que foi selado: indicado como em falta.
            Recovery.Resultado fora = cluster.lider.recuperar(35, 60);
            assertEquals(5, fora.registos().size());
            assertFalse(fora.emFalta().isEmpty());
        }
    }

    /** Desafios de posse detetam .bin alterados numa réplica e a cópia é reposta. */
    @Test
    void desafiosDePosseDetetamAdulteracao() throws Exception {
        try (Cluster cluster = new Cluster(temporaryDirectory)) {
            cluster.arrancarLider();
            for (String id : List.of("A", "B", "C")) {
                cluster.ligar(id, QUOTA);
            }
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 3,
                    ESPERA, "3 réplicas VIVA");
            escrever(cluster, 0, 60, 10);
            Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "DURAVEL");
            Cluster.esperar(cluster::consistente, ESPERA, "consistente");

            // Adulterar todos os .bin de B (todos os bytes, para o desafio apanhar sempre).
            try (Stream<Path> ficheiros = Files.list(cluster.chunks("B"))) {
                for (Path bin : ficheiros.filter(p -> p.toString().endsWith(".bin")).toList()) {
                    byte[] bytes = Files.readAllBytes(bin);
                    for (int i = 0; i < bytes.length; i++) {
                        bytes[i] ^= (byte) 0xFF;
                    }
                    Files.write(bin, bytes);
                }
            }
            Cluster.esperar(() -> cluster.eventosLider("POSSE_FALHOU").stream()
                    .anyMatch(l -> l.contains(";B;")), ESPERA * 2, "POSSE_FALHOU em B");
            Cluster.esperar(() -> cluster.eventosLider("REPARACAO").stream()
                    .anyMatch(l -> l.endsWith(";B")), ESPERA, "reparação de volta para B");
            assertTrue(cluster.eventosLider("POSSE_OK").size()
                    + cluster.eventosLider("POSSE_FALHOU").size() > 0);
        }
    }

    /** Uma réplica SUSPEITA não provoca reparações (com a Falha 4, provoca). */
    @Test
    void replicaSuspeitaNaoProvocaReparacao() throws Exception {
        for (boolean falha4 : new boolean[] {false, true}) {
            Path pasta = temporaryDirectory.resolve(falha4 ? "com-falha4" : "normal");
            Files.createDirectories(pasta);
            if (falha4) {
                System.setProperty("tpf.falha", "4");
            }
            try (Cluster cluster = new Cluster(pasta)) {
                cluster.arrancarLider();
                for (String id : List.of("A", "B", "C", "D")) {
                    cluster.ligar(id, QUOTA);
                }
                Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                        .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 4,
                        ESPERA, "4 VIVA");
                escrever(cluster, 0, 30, 10);
                Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "DURAVEL");
                Cluster.esperar(cluster::consistente, ESPERA, "consistente");
                String alvo = cluster.lider.catalog().entradas().get(0).replicas().get(0);

                // "kill -STOP": a réplica deixa de enviar HB durante algum tempo.
                ReplicaService congelada = cluster.replicas.get(alvo);
                cluster.hub.desligar(alvo);
                Cluster.esperar(() -> cluster.lider.registry().estado(alvo)
                        == ReplicaRegistry.State.SUSPEITA, ESPERA, "SUSPEITA");
                Thread.sleep(2 * Wire.RECONCILIACAO_MS + 100);
                // "kill -CONT": volta a ligar a mesma réplica.
                cluster.hub.ligar(alvo, congelada);
                congelada.iniciarEmMemoria(m -> cluster.hub.daReplica(alvo, m));
                Cluster.esperar(() -> cluster.lider.registry().estado(alvo)
                        == ReplicaRegistry.State.VIVA, ESPERA, "VIVA outra vez");

                if (falha4) {
                    assertFalse(cluster.eventosLider("REPARACAO").isEmpty(),
                            "Falha 4: reparações desnecessárias");
                    Cluster.esperar(() -> !cluster.eventosLider("EXCESSO").isEmpty(), ESPERA,
                            "Falha 4: excesso depois do regresso");
                } else {
                    assertTrue(cluster.eventosLider("REPARACAO").isEmpty(),
                            "SUSPEITA não deve provocar reparações");
                }
                Cluster.esperar(cluster::consistente, ESPERA, "converge para R");
            } finally {
                System.clearProperty("tpf.falha");
            }
        }
    }

    /** /config r converge sem intervenção: 3 → 2 → 4 → 3. */
    @Test
    void configRConverge() throws Exception {
        try (Cluster cluster = new Cluster(temporaryDirectory)) {
            cluster.arrancarLider();
            for (String id : List.of("A", "B", "C", "D")) {
                cluster.ligar(id, QUOTA);
            }
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 4,
                    ESPERA, "4 VIVA");
            escrever(cluster, 0, 40, 10);
            Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "DURAVEL");
            try {
                for (int r : new int[] {2, 4, 3}) {
                    cluster.lider.configurarR(r);
                    Cluster.esperar(cluster::consistente, ESPERA, "convergência para R=" + r);
                }
            } finally {
                Wire.setR(Wire.R);
            }
            assertFalse(cluster.eventosLider("CONFIG").isEmpty());
        }
    }

    /** O INVENTARIO de uma réplica que perdeu ficheiros retira as cópias e repara-as. */
    @Test
    void inventarioDetetaFicheirosApagados() throws Exception {
        try (Cluster cluster = new Cluster(temporaryDirectory)) {
            cluster.arrancarLider();
            for (String id : List.of("A", "B", "C", "D")) {
                cluster.ligar(id, QUOTA);
            }
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 4,
                    ESPERA, "4 VIVA");
            escrever(cluster, 0, 50, 10);
            Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "DURAVEL");
            Cluster.esperar(cluster::consistente, ESPERA, "consistente");

            String alvo = "D";
            cluster.matar(alvo);
            int apagados = 0;
            try (Stream<Path> ficheiros = Files.list(cluster.chunks(alvo))) {
                for (Path bin : ficheiros.filter(p -> p.toString().endsWith(".bin")).limit(3).toList()) {
                    Files.delete(bin);
                    apagados++;
                }
            }
            cluster.ligar(alvo, QUOTA);
            if (apagados > 0) {
                Cluster.esperar(() -> !cluster.eventosLider("INVENTARIO-FALTA").isEmpty(), ESPERA,
                        "INVENTARIO-FALTA");
            }
            Cluster.esperar(cluster::consistente, ESPERA, "reposto");
        }
    }

    /** O manifesto guardado numa réplica é cifrado: o texto dos registos não aparece. */
    @Test
    void replicasNaoGuardamTextoEmClaro() throws Exception {
        try (Cluster cluster = new Cluster(temporaryDirectory)) {
            cluster.arrancarLider();
            for (String id : List.of("A", "B", "C")) {
                cluster.ligar(id, QUOTA);
            }
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 3,
                    ESPERA, "3 VIVA");
            escrever(cluster, 0, 20, 10);
            Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "DURAVEL");
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .allMatch(s -> s.versaoManifesto() > 0), ESPERA, "manifesto");
            byte[] masterKey = Files.readAllBytes(cluster.pastaLider.resolve("master.key"));
            for (String id : List.of("A", "B", "C")) {
                try (Stream<Path> ficheiros = Files.walk(temporaryDirectory.resolve("dados-" + id))) {
                    for (Path p : ficheiros.filter(Files::isRegularFile).toList()) {
                        String conteudo = new String(Files.readAllBytes(p), StandardCharsets.ISO_8859_1);
                        assertFalse(conteudo.contains("registo-de-teste"), p.toString());
                        assertFalse(conteudo.contains(new String(masterKey, StandardCharsets.ISO_8859_1)));
                    }
                }
            }
        }
    }

    /**
     * 11(e) variante: uma réplica devolve um manifesto antigo e outra devolve um
     * manifesto verdadeiro com o número de versão (em claro) aumentado. A
     * recuperação total escolhe a versão mais alta que autentica e cuja versão
     * cifrada coincide; os outros são ignorados.
     */
    @Test
    void recuperacaoTotalIgnoraManifestoAntigoEVersaoForjada() throws Exception {
        try (Cluster cluster = new Cluster(temporaryDirectory)) {
            cluster.arrancarLider();
            for (String id : List.of("A", "B", "C")) {
                cluster.ligar(id, QUOTA);
            }
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .filter(s -> s.state() == ReplicaRegistry.State.VIVA).count() == 3,
                    ESPERA, "3 VIVA");
            escrever(cluster, 0, 10, 10);
            Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "DURAVEL");
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .allMatch(s -> s.versaoManifesto() > 0), ESPERA, "manifesto");
            Path manifestoA = temporaryDirectory.resolve("dados-A").resolve("manifesto.bin");
            String antigo = Files.readString(manifestoA).trim();

            escrever(cluster, 10, 20, 10);
            Cluster.esperar(() -> todosDuraveisComR(cluster), ESPERA, "DURAVEL 2");
            long antigoV = Wire.Manifesto.decode(antigo).versao();
            Cluster.esperar(() -> cluster.lider.registry().snapshots().stream()
                    .allMatch(s -> s.versaoManifesto() > antigoV), ESPERA, "manifesto novo");
            Thread.sleep(3 * Wire.RECONCILIACAO_MS);

            // A volta a ter o manifesto antigo; B reapresenta o antigo como v999.
            Files.writeString(manifestoA, antigo);
            Wire.Manifesto m = Wire.Manifesto.decode(antigo);
            Files.writeString(temporaryDirectory.resolve("dados-B").resolve("manifesto.bin"),
                    new Wire.Manifesto(999, m.chunkId(), m.versaoChave(), m.salt(), m.nonce(),
                            m.dados()).encode());

            cluster.matarLider();
            cluster.apagarDiscoLider();
            cluster.arrancarLider();

            assertTrue(cluster.eventosLider("MANIFESTO-IGNORADO").stream()
                    .anyMatch(l -> l.contains(";B;v999;versão em claro diferente")),
                    "versão forjada ignorada");
            assertTrue(cluster.eventosLider("MANIFESTO-IGNORADO").stream()
                    .anyMatch(l -> l.contains(";A;v" + antigoV + ";antigo")), "antigo ignorado");
            List<String> escolhido = cluster.eventosLider("MANIFESTO-ESCOLHIDO");
            assertTrue(escolhido.get(0).contains(";C;"), escolhido.toString());
            assertEquals(30, cluster.lider.registoStore().lerTodos().size());
            assertEquals(30, cluster.lider.registoStore().proximoLsn());
        }
    }

    private static void apagar(Path pasta) throws Exception {
        if (!Files.exists(pasta)) {
            return;
        }
        try (Stream<Path> ficheiros = Files.walk(pasta)) {
            for (Path p : ficheiros.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(p);
            }
        }
    }
}
