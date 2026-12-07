package tpf;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.SecureRandom;
import java.util.EnumSet;
import java.util.Set;

/**
 * Parâmetros do protocolo de escrita local.
 *
 * <p>Os valores podem ser substituídos com propriedades da JVM, por exemplo:
 * {@code -Dtpf.chunkMaxBytes=32768}.</p>
 */
public final class Wire {
    private static final int MASTER_KEY_BYTES = 32;
    private static final String MASTER_KEY_PROPERTY = "tpf.masterKey";
    private static final SecureRandom RANDOM = new SecureRandom();

    public static final int CHUNK_MAX_BYTES = positiveInt("tpf.chunkMaxBytes", 65_536);
    public static final int PAD_BYTES = positiveInt("tpf.padBytes", 4_096);
    public static final long SELAGEM_MS = positiveLong("tpf.selagemMs", 5_000L);
    public static final int PORTO = positiveInt("tpf.porto", 8_765);
    public static final long PERIODO_HB_MS = positiveLong("tpf.periodoHbMs", 2_000L);
    public static final long SUSPEITA_MS = positiveLong("tpf.suspeitaMs", 6_000L);
    public static final long MORTA_MS = positiveLong("tpf.mortaMs", 10_000L);
    public static final long TOKEN_VALIDADE_MS = positiveLong("tpf.tokenValidadeMs", 600_000L);
    public static final int R = positiveInt("tpf.R", 3);
    public static final int W_MIN = positiveInt("tpf.W_MIN", 2);
    public static final long ACK_TIMEOUT_MS = positiveLong("tpf.ackTimeoutMs", 4_000L);
    public static final int MAX_RONDAS = positiveInt("tpf.maxRondas", 3);
    public static final long MARGEM_BYTES = positiveLong("tpf.margemBytes", 65_536L);
    public static final double ALFA = nonNegativeDouble("tpf.alfa", 1.0);
    public static final long BACKOFF_MIN_MS = positiveLong("tpf.backoffMinMs", 1_000L);
    public static final long BACKOFF_MAX_MS = positiveLong("tpf.backoffMaxMs", 30_000L);

    // ---- E2-04: manutenção da replicação, manifesto e recuperação ----
    public static final long RECONCILIACAO_MS = positiveLong("tpf.reconciliacao", 5_000L);
    /**
     * Período máximo entre manifestos. Além disso, o reconciliador publica um
     * manifesto novo em qualquer ronda em que o catálogo tenha mudado. 30 s
     * (6 rondas) chega para refrescar réplicas que perderam uma versão, sem
     * gastar versões nem largura de banda quando nada muda. Ver o README.
     */
    public static final long MANIFESTO_MS = positiveLong("tpf.manifesto", 30_000L);
    public static final long ESPERA_MANIFESTO_MS = positiveLong("tpf.esperaManifesto", 10_000L);
    public static final int REPARACOES_POR_RONDA = positiveInt("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = 8;
    public static final int DESAFIO_BYTES = 1_024;

    /** Fator de replicação em execução; começa em {@link #R} e muda com /config r. */
    private static final java.util.concurrent.atomic.AtomicInteger R_ATUAL =
            new java.util.concurrent.atomic.AtomicInteger(R);

    static {
        if (PORTO > 65_535) {
            throw new IllegalArgumentException("tpf.porto tem de estar entre 1 e 65535");
        }
        if (W_MIN > R) {
            throw new IllegalArgumentException("tpf.W_MIN não pode ser superior a tpf.R");
        }
        if (BACKOFF_MAX_MS < BACKOFF_MIN_MS) {
            throw new IllegalArgumentException(
                    "tpf.backoffMaxMs não pode ser inferior a tpf.backoffMinMs");
        }
    }

    private Wire() {
    }

    /** R atual (alterável em execução por /config r). */
    public static int r() {
        return R_ATUAL.get();
    }

    /**
     * Altera R em execução. Recusa valores abaixo de W_MIN, porque nesse caso
     * max(W_MIN, ⌊R/2⌋+1) seria superior a R e nenhum chunk ficaria DURAVEL.
     */
    public static void setR(int novo) {
        if (novo < W_MIN) {
            throw new IllegalArgumentException("R tem de ser pelo menos W_MIN = " + W_MIN);
        }
        R_ATUAL.set(novo);
    }

    /** Número de ACK necessários para DURAVEL com o R atual: max(W_MIN, ⌊R/2⌋+1). */
    public static int ackNecessarios() {
        return Math.max(W_MIN, r() / 2 + 1);
    }

    /**
     * Falhas injetadas para os ensaios (secção 13). Ativam-se com
     * {@code -Dtpf.falha=4} ou várias com {@code -Dtpf.falha=1,6}. Lidas a cada
     * chamada para os testes poderem ativá-las em execução.
     */
    public static boolean falha(int numero) {
        String valor = System.getProperty("tpf.falha", "");
        for (String parte : valor.split(",")) {
            if (parte.trim().equals(Integer.toString(numero))) {
                return true;
            }
        }
        return false;
    }

    /** Primeiro campo de uma mensagem (o tipo). */
    public static String tipo(String mensagem) {
        int fim = mensagem.indexOf(';');
        return fim < 0 ? mensagem : mensagem.substring(0, fim);
    }

    // ------------------------------------------------------------------
    // Mensagens E2-04. Texto, campos separados por ';', bytes em Base64.
    // ------------------------------------------------------------------

    private static final java.util.regex.Pattern HEX64 =
            java.util.regex.Pattern.compile("[0-9a-f]{64}");
    private static final java.util.regex.Pattern ID =
            java.util.regex.Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final java.util.regex.Pattern PEDIDO =
            java.util.regex.Pattern.compile("[A-Za-z0-9-]{1,40}");

    /** Pedido usado nos INVENTARIO enviados espontaneamente após a ligação. */
    public static final String PEDIDO_ESPONTANEO = "0";

    /** FETCH;&lt;pedido&gt;;&lt;chunkId&gt; (líder → tpf-r-&lt;id&gt;). */
    public record Fetch(String pedido, String chunkId) {
        public Fetch {
            exigirPedido(pedido);
            exigirHex(chunkId);
        }

        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static Fetch decode(String mensagem) {
            String[] f = campos(mensagem, "FETCH", 3);
            return new Fetch(f[1], f[2]);
        }
    }

    /**
     * DATA;&lt;replica&gt;;&lt;pedido&gt;;&lt;chunkId&gt;;&lt;versaoChave&gt;;&lt;salt&gt;;&lt;nonce&gt;;&lt;dados&gt;
     * (réplica → tpf-lider).
     */
    public record Data(String replica, String pedido, String chunkId, int versaoChave,
                       byte[] salt, byte[] nonce, byte[] dados) {
        public Data {
            exigirId(replica);
            exigirPedido(pedido);
            exigirHex(chunkId);
            java.util.Objects.requireNonNull(salt, "salt");
            java.util.Objects.requireNonNull(nonce, "nonce");
            java.util.Objects.requireNonNull(dados, "dados");
        }

        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }

        public static Data decode(String mensagem) {
            String[] f = campos(mensagem, "DATA", 8);
            return new Data(f[1], f[2], f[3], inteiro(f[4]), deB64(f[5]), deB64(f[6]),
                    deB64(f[7]));
        }

        /** Converte para o formato usado por {@link ChunkCrypto#open}. */
        public ChunkCrypto.SealedData selado() {
            return new ChunkCrypto.SealedData(versaoChave, salt, nonce, dados, chunkId);
        }
    }

    /** DELETE;&lt;chunkId&gt; (líder → tpf-r-&lt;id&gt;). */
    public record Delete(String chunkId) {
        public Delete {
            exigirHex(chunkId);
        }

        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static Delete decode(String mensagem) {
            return new Delete(campos(mensagem, "DELETE", 2)[1]);
        }
    }

    /**
     * MANIFESTO;&lt;versao&gt;;&lt;chunkId&gt;;&lt;versaoChave&gt;;&lt;salt&gt;;&lt;nonce&gt;;&lt;dados&gt;
     * (líder → tpf-r-&lt;id&gt; e réplica → tpf-lider). O chunkId é o SHA-256 dos
     * dados cifrados.
     */
    public record Manifesto(long versao, String chunkId, int versaoChave, byte[] salt,
                            byte[] nonce, byte[] dados) {
        public Manifesto {
            if (versao < 1) {
                throw new IllegalArgumentException("Versão de manifesto inválida");
            }
            exigirHex(chunkId);
            java.util.Objects.requireNonNull(salt, "salt");
            java.util.Objects.requireNonNull(nonce, "nonce");
            java.util.Objects.requireNonNull(dados, "dados");
        }

        public static Manifesto de(long versao, ChunkCrypto.SealedData selado) {
            return new Manifesto(versao, selado.chunkId(), selado.keyVersion(), selado.salt(),
                    selado.nonce(), selado.ciphertext());
        }

        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";" + b64(salt)
                    + ";" + b64(nonce) + ";" + b64(dados);
        }

        public static Manifesto decode(String mensagem) {
            String[] f = campos(mensagem, "MANIFESTO", 7);
            return new Manifesto(longo(f[1]), f[2], inteiro(f[3]), deB64(f[4]), deB64(f[5]),
                    deB64(f[6]));
        }

        public ChunkCrypto.SealedData selado() {
            return new ChunkCrypto.SealedData(versaoChave, salt, nonce, dados, chunkId);
        }
    }

    /** MANIFESTO?;&lt;pedido&gt; (líder → tpf-ctl). */
    public record ManifestoPedido(String pedido) {
        public ManifestoPedido {
            exigirPedido(pedido);
        }

        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static ManifestoPedido decode(String mensagem) {
            return new ManifestoPedido(campos(mensagem, "MANIFESTO?", 2)[1]);
        }
    }

    /** INVENTARIO?;&lt;pedido&gt; (líder → tpf-r-&lt;id&gt; ou tpf-ctl). */
    public record InventarioPedido(String pedido) {
        public InventarioPedido {
            exigirPedido(pedido);
        }

        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static InventarioPedido decode(String mensagem) {
            return new InventarioPedido(campos(mensagem, "INVENTARIO?", 2)[1]);
        }
    }

    /**
     * INVENTARIO;&lt;replica&gt;;&lt;pedido&gt;;&lt;n&gt;;&lt;chunkId&gt;,&lt;chunkId&gt;,... (réplica → tpf-lider).
     * O pedido é {@link #PEDIDO_ESPONTANEO} no inventário enviado após cada ligação.
     */
    public record Inventario(String replica, String pedido, java.util.List<String> chunkIds) {
        public Inventario {
            exigirId(replica);
            exigirPedido(pedido);
            chunkIds = java.util.List.copyOf(chunkIds);
            chunkIds.forEach(Wire::exigirHex);
        }

        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";"
                    + String.join(",", chunkIds);
        }

        public static Inventario decode(String mensagem) {
            String[] f = campos(mensagem, "INVENTARIO", 5);
            java.util.List<String> ids = f[4].isEmpty()
                    ? java.util.List.of() : java.util.List.of(f[4].split(",", -1));
            if (ids.size() != inteiro(f[3])) {
                throw new IllegalArgumentException("INVENTARIO com contagem errada");
            }
            return new Inventario(f[1], f[2], ids);
        }
    }

    /**
     * POSSE?;&lt;pedido&gt;;&lt;chunkId&gt;;&lt;inicio&gt;;&lt;comprimento&gt;;&lt;nonce&gt;
     * (líder → tpf-r-&lt;id&gt;).
     */
    public record PosseDesafio(String pedido, String chunkId, int inicio, int comprimento,
                               byte[] nonce) {
        public PosseDesafio {
            exigirPedido(pedido);
            exigirHex(chunkId);
            if (inicio < 0 || comprimento <= 0) {
                throw new IllegalArgumentException("Intervalo de POSSE? inválido");
            }
            java.util.Objects.requireNonNull(nonce, "nonce");
        }

        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";"
                    + b64(nonce);
        }

        public static PosseDesafio decode(String mensagem) {
            String[] f = campos(mensagem, "POSSE?", 6);
            return new PosseDesafio(f[1], f[2], inteiro(f[3]), inteiro(f[4]), deB64(f[5]));
        }
    }

    /** POSSE;&lt;replica&gt;;&lt;pedido&gt;;&lt;sha256(nonce || bytes)&gt; (réplica → tpf-lider). */
    public record Posse(String replica, String pedido, String hash) {
        public Posse {
            exigirId(replica);
            exigirPedido(pedido);
            exigirHex(hash);
        }

        public String encode() {
            return "POSSE;" + replica + ";" + pedido + ";" + hash;
        }

        public static Posse decode(String mensagem) {
            String[] f = campos(mensagem, "POSSE", 4);
            return new Posse(f[1], f[2], f[3]);
        }
    }

    /** SHA-256 em hexadecimal minúsculo. */
    public static String sha256Hex(byte[]... partes) {
        try {
            java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
            for (byte[] parte : partes) {
                digest.update(parte);
            }
            return java.util.HexFormat.of().formatHex(digest.digest());
        } catch (java.security.NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 indisponível", exception);
        }
    }

    private static String[] campos(String mensagem, String tipo, int n) {
        java.util.Objects.requireNonNull(mensagem, "mensagem");
        String[] f = mensagem.split(";", -1);
        if (f.length != n || !f[0].equals(tipo)) {
            throw new IllegalArgumentException("Mensagem " + tipo + " inválida");
        }
        return f;
    }

    private static void exigirHex(String valor) {
        if (valor == null || !HEX64.matcher(valor).matches()) {
            throw new IllegalArgumentException("chunkId/hash inválido");
        }
    }

    private static void exigirId(String valor) {
        if (valor == null || !ID.matcher(valor).matches()) {
            throw new IllegalArgumentException("Id de réplica inválido");
        }
    }

    private static void exigirPedido(String valor) {
        if (valor == null || !PEDIDO.matcher(valor).matches()) {
            throw new IllegalArgumentException("Pedido inválido");
        }
    }

    private static int inteiro(String valor) {
        try {
            return Integer.parseInt(valor);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Inteiro inválido: " + valor, exception);
        }
    }

    private static long longo(String valor) {
        try {
            return Long.parseLong(valor);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Inteiro inválido: " + valor, exception);
        }
    }

    private static String b64(byte[] bytes) {
        return java.util.Base64.getEncoder().encodeToString(bytes);
    }

    private static byte[] deB64(String texto) {
        return java.util.Base64.getDecoder().decode(texto);
    }

    /**
     * Obtém a chave mestra no caminho configurado ou em {@code master.key}.
     *
     * <p>Se o ficheiro ainda não existir, a criação é feita com {@code CREATE_NEW}
     * para evitar substituir uma chave existente por acidente. A escrita é
     * forçada para o disco antes de a chave ser devolvida.</p>
     *
     * @return uma cópia dos 32 bytes da chave mestra
     * @throws IllegalStateException se a chave não puder ser criada ou lida
     */
    public static byte[] loadOrCreateMasterKey() {
        String configuredPath = System.getProperty(MASTER_KEY_PROPERTY, "master.key");
        return loadOrCreateMasterKey(Path.of(configuredPath));
    }

    /**
     * Variante testável que permite indicar diretamente o caminho da chave.
     */
    public static byte[] loadOrCreateMasterKey(Path path) {
        try {
            if (Files.exists(path)) {
                byte[] key = Files.readAllBytes(path);
                if (key.length != MASTER_KEY_BYTES) {
                    throw new IllegalStateException(
                            "A master.key tem de ter exatamente 32 bytes: " + path);
                }
                restrictToOwner(path);
                return key;
            }

            byte[] key = new byte[MASTER_KEY_BYTES];
            RANDOM.nextBytes(key);

            // CREATE_NEW falha se outro processo criar a chave entretanto.
            try (FileChannel channel = FileChannel.open(path,
                    java.nio.file.StandardOpenOption.CREATE_NEW,
                    java.nio.file.StandardOpenOption.WRITE)) {
                java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(key);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            restrictToOwner(path);
            return key;
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível preparar a master.key: " + path,
                    exception);
        }
    }

    /**
     * Em sistemas POSIX aplica leitura apenas para o dono. Em sistemas sem
     * suporte POSIX, usa a API portátil como melhor aproximação disponível.
     */
    private static void restrictToOwner(Path path) throws IOException {
        try {
            Set<PosixFilePermission> ownerOnly = EnumSet.of(
                    PosixFilePermission.OWNER_READ);
            Files.setPosixFilePermissions(path, ownerOnly);
        } catch (UnsupportedOperationException exception) {
            // Windows não expõe permissões POSIX através desta API.
            path.toFile().setReadable(false, false);
            path.toFile().setReadable(true, true);
            path.toFile().setWritable(false, false);
            path.toFile().setExecutable(false, false);
        }
    }

    private static int positiveInt(String property, int defaultValue) {
        String value = System.getProperty(property);
        if (value == null) {
            return defaultValue;
        }

        try {
            int parsed = Integer.parseInt(value);
            if (parsed <= 0) {
                throw new IllegalArgumentException(
                        "A propriedade " + property + " tem de ser positiva: " + value);
            }
            return parsed;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(
                    "A propriedade " + property + " não é um inteiro válido: " + value,
                    exception);
        }
    }

    private static long positiveLong(String property, long defaultValue) {
        String value = System.getProperty(property);
        if (value == null) {
            return defaultValue;
        }

        try {
            long parsed = Long.parseLong(value);
            if (parsed <= 0) {
                throw new IllegalArgumentException(
                        "A propriedade " + property + " tem de ser positiva: " + value);
            }
            return parsed;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(
                    "A propriedade " + property + " não é um inteiro válido: " + value,
                    exception);
        }
    }

    private static double nonNegativeDouble(String property, double defaultValue) {
        String value = System.getProperty(property);
        if (value == null) {
            return defaultValue;
        }

        try {
            double parsed = Double.parseDouble(value);
            if (!Double.isFinite(parsed) || parsed < 0) {
                throw new IllegalArgumentException(
                        "A propriedade " + property + " tem de ser não negativa: " + value);
            }
            return parsed;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(
                    "A propriedade " + property + " não é um decimal válido: " + value,
                    exception);
        }
    }
}
