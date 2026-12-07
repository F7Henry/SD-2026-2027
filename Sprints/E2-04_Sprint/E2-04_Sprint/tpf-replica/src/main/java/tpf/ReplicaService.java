package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Réplica voluntária: registo Ed25519, heartbeats, inventário e armazenamento
 * de chunks e manifestos apenas cifrados.
 *
 * <p>A réplica nunca decifra nada. Verifica apenas o SHA-256 do texto cifrado
 * quando recebe um STORE (integridade). A autenticidade (tag GCM) só o líder
 * consegue verificar. Em FETCH devolve o que tem sem verificar nem corrigir.</p>
 */
public final class ReplicaService implements AutoCloseable {
    private final String id;
    private final URI hubUri;
    private final long quota;
    private final Path dataDirectory;
    private final Path chunksDirectory;
    private final Path manifestoPath;
    private final Path eventsPath;
    private final Path registeredMarker;
    private final PrivateKey privateKey;
    private final PublicKey publicKey;
    private final String firstRegistrationToken;
    private final HttpClient client = HttpClient.newHttpClient();
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean reconnectScheduled = new AtomicBoolean();
    private final Object envioLock = new Object();
    private CompletableFuture<?> ultimoEnvio = CompletableFuture.completedFuture(null);
    private volatile WebSocket socket;
    private volatile long used;
    private volatile long versaoManifesto;
    private volatile long reconnectDelay = Wire.BACKOFF_MIN_MS;
    private volatile boolean closed;

    /** Só para testes: substitui o WebSocket por um transporte em memória. */
    private volatile Consumer<String> transporteTeste;

    public ReplicaService(String id, URI hubUri, long quota, String token) {
        this(id, hubUri, quota, token, Path.of("."));
    }

    ReplicaService(String id, URI hubUri, long quota, String token, Path rootDirectory) {
        if (id == null || !id.matches("[A-Za-z0-9._-]{1,64}")) {
            throw new IllegalArgumentException("Id de réplica inválido");
        }
        if (hubUri == null) {
            throw new IllegalArgumentException("A URI do hub é obrigatória");
        }
        if (quota <= 0) {
            throw new IllegalArgumentException("A quota tem de ser positiva");
        }
        this.id = id;
        this.hubUri = hubUri;
        this.quota = quota;
        this.firstRegistrationToken = token;
        this.dataDirectory = rootDirectory.resolve("dados-" + id);
        this.chunksDirectory = dataDirectory.resolve("chunks");
        this.manifestoPath = dataDirectory.resolve("manifesto.bin");
        this.eventsPath = rootDirectory.resolve("eventos-" + id + ".txt");
        this.registeredMarker = dataDirectory.resolve("registada");
        KeyPair keys = loadOrCreateKeys(dataDirectory);
        this.privateKey = keys.getPrivate();
        this.publicKey = keys.getPublic();
        this.used = calculateUsed();
        this.versaoManifesto = lerVersaoManifesto();
        gravarQuota();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "tpf-replica-" + id);
            thread.setDaemon(true);
            return thread;
        });
    }

    public void start() {
        if (!Files.exists(registeredMarker) && (firstRegistrationToken == null
                || firstRegistrationToken.isBlank())) {
            throw new IllegalArgumentException("O primeiro arranque exige um token");
        }
        scheduler.scheduleAtFixedRate(this::sendHeartbeat,
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
        connect();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        scheduler.shutdownNow();
        WebSocket current = socket;
        if (current != null) {
            current.sendClose(WebSocket.NORMAL_CLOSURE, "shutdown");
        }
    }

    // ------------------------------------------------------------------
    // Ganchos para testes/simulação em memória (sem WebSocket).
    // ------------------------------------------------------------------

    /**
     * Arranca a réplica ligada a um transporte em memória: tudo o que a réplica
     * enviaria pelo WebSocket vai para {@code transporte}, e a réplica comporta-se
     * como se já tivesse sido autenticada pelo hub.
     */
    void iniciarEmMemoria(Consumer<String> transporte) {
        this.transporteTeste = transporte;
        scheduler.scheduleAtFixedRate(this::sendHeartbeat,
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
        aoAutenticar();
    }

    /** Entrega uma mensagem recebida (como se viesse do hub). */
    void receber(String texto) {
        if (!closed) {
            onText(texto);
        }
    }

    boolean fechada() {
        return closed;
    }

    // ------------------------------------------------------------------
    // Ligação, autenticação e religação (E2-03)
    // ------------------------------------------------------------------

    private void connect() {
        if (closed) {
            return;
        }
        try {
            client.newWebSocketBuilder().buildAsync(hubUri, new Listener())
                    .exceptionally(failure -> {
                        log("ERRO", "Ligação falhou: " + failure.getMessage());
                        scheduleReconnect();
                        return null;
                    });
        } catch (RuntimeException exception) {
            log("ERRO", "Ligação falhou: " + exception.getMessage());
            scheduleReconnect();
        }
    }

    private void scheduleReconnect() {
        if (closed || !reconnectScheduled.compareAndSet(false, true)) {
            return;
        }
        long delay = reconnectDelay;
        log("RELIGAR", Long.toString(delay));
        reconnectDelay = reconnectDelay >= Wire.BACKOFF_MAX_MS / 2
                ? Wire.BACKOFF_MAX_MS : Math.min(Wire.BACKOFF_MAX_MS, reconnectDelay * 2);
        scheduler.schedule(() -> {
            reconnectScheduled.set(false);
            connect();
        }, delay, TimeUnit.MILLISECONDS);
    }

    private void onConnected(WebSocket webSocket) {
        synchronized (envioLock) {
            socket = webSocket;
            ultimoEnvio = CompletableFuture.completedFuture(null);
        }
        reconnectScheduled.set(false);
        reconnectDelay = Wire.BACKOFF_MIN_MS;
        log("LIGADO", hubUri.toString());
        if (Files.exists(registeredMarker)) {
            send("OLA;" + id);
        } else {
            String encodedKey = Base64.getEncoder().encodeToString(publicKey.getEncoded());
            send("OLA;" + id + ";" + encodedKey + ";" + firstRegistrationToken);
        }
    }

    private void onText(String text) {
        if (text.startsWith("DESAFIO;")) {
            String[] fields = text.split(";", -1);
            if (fields.length != 2) {
                failConnection("DESAFIO inválido");
                return;
            }
            try {
                Signature signer = Signature.getInstance("Ed25519");
                signer.initSign(privateKey);
                signer.update(("tpf-registo|" + id + "|" + fields[1])
                        .getBytes(StandardCharsets.UTF_8));
                String signature = Base64.getEncoder().encodeToString(signer.sign());
                send("PROVA;" + id + ";" + signature);
            } catch (Exception exception) {
                failConnection("Não foi possível assinar o desafio: " + exception.getMessage());
            }
        } else if (text.equals("AUTENTICADA;" + id)) {
            try {
                Files.createDirectories(dataDirectory);
                Files.writeString(registeredMarker, "ok" + System.lineSeparator(),
                        StandardCharsets.UTF_8);
                aoAutenticar();
            } catch (IOException exception) {
                log("ERRO", "Não foi possível gravar o estado de registo: "
                        + exception.getMessage());
            }
        } else if (text.startsWith("PUB;tpf-r-" + id + ";")) {
            processar(text.substring(("PUB;tpf-r-" + id + ";").length()), true);
        } else if (text.startsWith("PUB;tpf-ctl;")) {
            processar(text.substring("PUB;tpf-ctl;".length()), false);
        } else if (text.startsWith("PUB;")) {
            log("ERRO", "Mensagem recebida num tópico inesperado");
        }
    }

    private void aoAutenticar() {
        send("SUB;tpf-r-" + id);
        send("SUB;tpf-ctl");
        publicarInventario(Wire.PEDIDO_ESPONTANEO);
    }

    // ------------------------------------------------------------------
    // Pedidos do líder
    // ------------------------------------------------------------------

    /**
     * Encaminha um pedido do líder. Em tpf-ctl (difusão) só se aceitam
     * MANIFESTO? e INVENTARIO?; os restantes só no tópico próprio.
     */
    private void processar(String payload, boolean topicoProprio) {
        String tipo = Wire.tipo(payload);
        try {
            switch (tipo) {
                case "MANIFESTO?" -> handleManifestoPedido(Wire.ManifestoPedido.decode(payload));
                case "INVENTARIO?" -> publicarInventario(
                        Wire.InventarioPedido.decode(payload).pedido());
                default -> {
                    if (!topicoProprio) {
                        log("ERRO", tipo + " recebido por difusão");
                        return;
                    }
                    switch (tipo) {
                        case "STORE" -> handleStore(payload);
                        case "FETCH" -> handleFetch(Wire.Fetch.decode(payload));
                        case "DELETE" -> handleDelete(Wire.Delete.decode(payload));
                        case "MANIFESTO" -> handleManifesto(payload);
                        case "POSSE?" -> handlePosse(Wire.PosseDesafio.decode(payload));
                        default -> log("ERRO", "Pedido desconhecido " + tipo);
                    }
                }
            }
        } catch (IllegalArgumentException exception) {
            log("ERRO", tipo + " inválido: " + exception.getMessage());
        }
    }

    private synchronized void handleStore(String payload) {
        String[] fields = payload.split(";", 4);
        if (fields.length != 4 || !fields[0].equals("STORE")
                || !fields[1].matches("[0-9a-f]{64}")) {
            log("ERRO", "STORE inválido");
            return;
        }
        String chunkId = fields[1];
        try {
            used = calculateUsed();
            byte[] header = Base64.getDecoder().decode(fields[2]);
            byte[] ciphertext = Base64.getDecoder().decode(fields[3]);
            Path binaryPath = chunksDirectory.resolve(chunkId + ".bin");
            Path headerPath = chunksDirectory.resolve(chunkId + ".hdr");
            if (!sha256Hex(ciphertext).equals(chunkId)) {
                log("ERRO", "Hash inválido em STORE " + chunkId);
                return;
            }
            boolean binaryExists = Files.exists(binaryPath);
            boolean headerExists = Files.exists(headerPath);
            long existingSize = 0;
            if (binaryExists) {
                byte[] existing = Files.readAllBytes(binaryPath);
                existingSize = existing.length;
                if (!sha256Hex(existing).equals(chunkId)) {
                    // Cópia local corrompida (ex.: POSSE_FALHOU): o STORE do líder traz
                    // bytes válidos, por isso a cópia é substituída.
                    log("STORE", chunkId + " substitui cópia corrompida");
                    binaryExists = false;
                }
            }
            if (binaryExists && headerExists
                    && MessageDigest.isEqual(Files.readAllBytes(headerPath), header)) {
                publishAck(chunkId);
                log("STORE", chunkId + " duplicado");
                return;
            }
            long additionalBytes = binaryExists ? 0 : ciphertext.length - existingSize;
            if (Math.addExact(used, additionalBytes) > quota) {
                log("QUOTA", chunkId);
                return;
            }
            if (Wire.falha(3)) {
                // Falha 3 (injetada): ACK antes de gravar, e a réplica termina logo a seguir.
                publishAck(chunkId);
                log("ERRO", "FALHA3 ACK antes de gravar " + chunkId);
                morrer();
                return;
            }
            Files.createDirectories(chunksDirectory);
            if (!binaryExists) {
                atomicWrite(binaryPath, ciphertext);
            }
            atomicWrite(headerPath, header);
            used = calculateUsed();
            log("STORE", chunkId);
            // O ACK só sai depois de os dois ficheiros estarem gravados com ATOMIC_MOVE.
            publishAck(chunkId);
        } catch (IllegalArgumentException exception) {
            log("ERRO", "STORE inválido: " + exception.getMessage());
        } catch (IOException exception) {
            log("ERRO", "Não foi possível persistir STORE: " + exception.getMessage());
        }
    }

    /**
     * FETCH: devolve os bytes tal como estão no disco. Se o chunk não existir,
     * não responde (o líder passa à réplica seguinte ao fim de ACK_TIMEOUT_MS).
     */
    private synchronized void handleFetch(Wire.Fetch fetch) {
        Path binaryPath = chunksDirectory.resolve(fetch.chunkId() + ".bin");
        Path headerPath = chunksDirectory.resolve(fetch.chunkId() + ".hdr");
        if (!Files.exists(binaryPath) || !Files.exists(headerPath)) {
            log("FETCH", fetch.chunkId() + " inexistente");
            return;
        }
        try {
            ChunkCrypto.SealedData selado = Sealed.deFicheiros(fetch.chunkId(),
                    Files.readAllBytes(headerPath), Files.readAllBytes(binaryPath));
            publishToLeader(new Wire.Data(id, fetch.pedido(), fetch.chunkId(),
                    selado.keyVersion(), selado.salt(), selado.nonce(), selado.ciphertext())
                    .encode());
            log("FETCH", fetch.chunkId());
        } catch (IOException | IllegalArgumentException exception) {
            log("ERRO", "FETCH " + fetch.chunkId() + ": " + exception.getMessage());
        }
    }

    private synchronized void handleDelete(Wire.Delete delete) {
        try {
            boolean apagou = Files.deleteIfExists(chunksDirectory.resolve(delete.chunkId() + ".bin"));
            Files.deleteIfExists(chunksDirectory.resolve(delete.chunkId() + ".hdr"));
            used = calculateUsed();
            log("REMOVIDO", delete.chunkId() + (apagou ? "" : " inexistente"));
        } catch (IOException exception) {
            log("ERRO", "DELETE " + delete.chunkId() + ": " + exception.getMessage());
        }
    }

    /**
     * Guarda o manifesto só se a versão for superior à guardada. A réplica não o
     * consegue abrir; guarda a mensagem inteira (cifrada) em manifesto.bin.
     */
    private synchronized void handleManifesto(String payload) {
        Wire.Manifesto manifesto = Wire.Manifesto.decode(payload);
        if (manifesto.versao() <= versaoManifesto) {
            log("MANIFESTO", "v" + manifesto.versao() + " ignorado (guardada v"
                    + versaoManifesto + ")");
            return;
        }
        if (!sha256Hex(manifesto.dados()).equals(manifesto.chunkId())) {
            log("ERRO", "Manifesto v" + manifesto.versao() + " com hash inválido");
            return;
        }
        try {
            Files.createDirectories(dataDirectory);
            atomicWrite(manifestoPath, manifesto.encode().getBytes(StandardCharsets.UTF_8));
            versaoManifesto = manifesto.versao();
            log("MANIFESTO", "v" + manifesto.versao());
        } catch (IOException exception) {
            log("ERRO", "Não foi possível gravar o manifesto: " + exception.getMessage());
        }
    }

    private synchronized void handleManifestoPedido(Wire.ManifestoPedido pedido) {
        if (!Files.exists(manifestoPath)) {
            log("MANIFESTO?", "sem manifesto");
            return;
        }
        try {
            String guardado = Files.readString(manifestoPath, StandardCharsets.UTF_8).trim();
            Wire.Manifesto.decode(guardado);
            publishToLeader(guardado);
            log("MANIFESTO?", "enviado v" + versaoManifesto);
        } catch (IOException | IllegalArgumentException exception) {
            log("ERRO", "Manifesto guardado ilegível: " + exception.getMessage());
        }
    }

    private synchronized void handlePosse(Wire.PosseDesafio desafio) {
        Path binaryPath = chunksDirectory.resolve(desafio.chunkId() + ".bin");
        try {
            if (!Files.exists(binaryPath)) {
                log("POSSE", desafio.chunkId() + " inexistente");
                return;
            }
            byte[] bin = Files.readAllBytes(binaryPath);
            long fim = (long) desafio.inicio() + desafio.comprimento();
            if (fim > bin.length) {
                log("POSSE", desafio.chunkId() + " intervalo fora do ficheiro");
                return;
            }
            byte[] fatia = Arrays.copyOfRange(bin, desafio.inicio(), (int) fim);
            publishToLeader(new Wire.Posse(id, desafio.pedido(),
                    Wire.sha256Hex(desafio.nonce(), fatia)).encode());
        } catch (IOException exception) {
            log("ERRO", "POSSE? " + desafio.chunkId() + ": " + exception.getMessage());
        }
    }

    private synchronized void publicarInventario(String pedido) {
        publishToLeader(new Wire.Inventario(id, pedido, chunkIds()).encode());
    }

    // ------------------------------------------------------------------
    // Envio
    // ------------------------------------------------------------------

    private void publishAck(String chunkId) {
        publishToLeader("ACK;" + id + ";" + chunkId + ";" + chunkId);
    }

    private void sendHeartbeat() {
        if (ligada()) {
            publishToLeader("HB;" + id + ";" + used + ";" + quota + ";" + versaoManifesto);
        }
    }

    private boolean ligada() {
        if (transporteTeste != null) {
            return !closed;
        }
        WebSocket current = socket;
        return current != null && !current.isOutputClosed();
    }

    private void publishToLeader(String payload) {
        send("PUB;tpf-lider;" + payload);
    }

    /**
     * O WebSocket do JDK só aceita um sendText de cada vez. Como o HB (thread do
     * temporizador) e as respostas (thread do listener) podem enviar ao mesmo
     * tempo, os envios são encadeados.
     */
    private void send(String message) {
        Consumer<String> teste = transporteTeste;
        if (teste != null) {
            if (!closed) {
                teste.accept(message);
            }
            return;
        }
        synchronized (envioLock) {
            WebSocket current = socket;
            if (current == null || current.isOutputClosed()) {
                return;
            }
            ultimoEnvio = ultimoEnvio.handle((ignored, failure) -> null)
                    .thenCompose(ignored -> current.sendText(message, true))
                    .whenComplete((ignored, failure) -> {
                        if (failure != null) {
                            log("ERRO", "Falha ao enviar mensagem: " + failure.getMessage());
                        }
                    });
        }
    }

    private void failConnection(String reason) {
        log("ERRO", reason);
        WebSocket current = socket;
        if (current != null && !current.isOutputClosed()) {
            current.sendClose(WebSocket.NORMAL_CLOSURE, reason);
        }
    }

    /** Falha 3: termina o processo como um kill -9, depois de o ACK sair. */
    private void morrer() {
        if (transporteTeste != null) {
            close();
            return;
        }
        CompletableFuture<?> pendente;
        synchronized (envioLock) {
            pendente = ultimoEnvio;
        }
        try {
            pendente.get(1, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // Termina de qualquer forma.
        }
        Runtime.getRuntime().halt(137);
    }

    // ------------------------------------------------------------------
    // Ficheiros
    // ------------------------------------------------------------------

    private long calculateUsed() {
        if (!Files.isDirectory(chunksDirectory)) {
            return 0;
        }
        try (var files = Files.list(chunksDirectory)) {
            return files.filter(path -> path.getFileName().toString().endsWith(".bin"))
                    .mapToLong(path -> {
                        try {
                            return Files.size(path);
                        } catch (IOException exception) {
                            throw new IllegalStateException("Não foi possível medir " + path,
                                    exception);
                        }
                    }).reduce(0L, Math::addExact);
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível calcular a ocupação", exception);
        }
    }

    private List<String> chunkIds() {
        if (!Files.isDirectory(chunksDirectory)) {
            return List.of();
        }
        try (var files = Files.list(chunksDirectory)) {
            return files.map(path -> path.getFileName().toString())
                    .filter(name -> name.endsWith(".bin"))
                    .map(name -> name.substring(0, name.length() - 4))
                    .filter(name -> name.matches("[0-9a-f]{64}"))
                    .sorted().toList();
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível construir o inventário", exception);
        }
    }

    private long lerVersaoManifesto() {
        if (!Files.exists(manifestoPath)) {
            return 0;
        }
        try {
            return Wire.Manifesto.decode(
                    Files.readString(manifestoPath, StandardCharsets.UTF_8).trim()).versao();
        } catch (IOException | IllegalArgumentException exception) {
            log("ERRO", "manifesto.bin ilegível: " + exception.getMessage());
            return 0;
        }
    }

    /** A quota fica num ficheiro para a ferramenta ArquivoCheck (só lê ficheiros). */
    private void gravarQuota() {
        try {
            Files.writeString(dataDirectory.resolve("quota.txt"), Long.toString(quota),
                    StandardCharsets.UTF_8);
        } catch (IOException exception) {
            log("ERRO", "Não foi possível gravar quota.txt: " + exception.getMessage());
        }
    }

    private void log(String type, String detail) {
        try {
            Files.writeString(eventsPath, Instant.now() + ";" + type + ";" + detail
                            + System.lineSeparator(), StandardCharsets.UTF_8,
                    java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.APPEND);
        } catch (IOException exception) {
            System.err.println("Não foi possível escrever " + eventsPath + ": "
                    + exception.getMessage());
        }
    }

    private static KeyPair loadOrCreateKeys(Path directory) {
        Path privatePath = directory.resolve("chave-privada.pk8");
        Path publicPath = directory.resolve("chave-publica.x509");
        try {
            Files.createDirectories(directory);
            restrictOwner(directory, true);
            if (Files.exists(privatePath) && Files.exists(publicPath)) {
                restrictOwner(privatePath, false);
                KeyFactory factory = KeyFactory.getInstance("Ed25519");
                PrivateKey privateKey = factory.generatePrivate(
                        new PKCS8EncodedKeySpec(Files.readAllBytes(privatePath)));
                PublicKey publicKey = factory.generatePublic(
                        new X509EncodedKeySpec(Files.readAllBytes(publicPath)));
                restrictOwner(privatePath, false);
                return new KeyPair(publicKey, privateKey);
            }
            if (Files.exists(privatePath) || Files.exists(publicPath)) {
                throw new IllegalStateException("Par de chaves incompleto em " + directory);
            }
            KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
            KeyPair pair = generator.generateKeyPair();
            try {
                Files.createFile(privatePath, java.nio.file.attribute.PosixFilePermissions
                        .asFileAttribute(EnumSet.of(PosixFilePermission.OWNER_READ,
                                PosixFilePermission.OWNER_WRITE)));
            } catch (UnsupportedOperationException exception) {
                Files.createFile(privatePath);
                restrictOwner(privatePath, false);
            }
            Files.write(privatePath, pair.getPrivate().getEncoded());
            Files.write(publicPath, pair.getPublic().getEncoded());
            restrictOwner(privatePath, false);
            restrictOwner(publicPath, false);
            return pair;
        } catch (Exception exception) {
            throw new IllegalStateException("Não foi possível preparar as chaves Ed25519",
                    exception);
        }
    }

    private static void restrictOwner(Path path, boolean directory) throws IOException {
        try {
            Set<PosixFilePermission> permissions = directory
                    ? EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
                            PosixFilePermission.OWNER_EXECUTE)
                    : EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);
            Files.setPosixFilePermissions(path, permissions);
        } catch (UnsupportedOperationException exception) {
            path.toFile().setReadable(false, false);
            path.toFile().setReadable(true, true);
            path.toFile().setWritable(false, false);
            path.toFile().setWritable(true, true);
            if (directory) {
                path.toFile().setExecutable(true, true);
            }
        }
    }

    private static void atomicWrite(Path destination, byte[] bytes) throws IOException {
        Path temporary = destination.resolveSibling(destination.getFileName() + ".tmp");
        Files.write(temporary, bytes);
        Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
    }

    private static String sha256Hex(byte[] bytes) {
        return Wire.sha256Hex(bytes);
    }

    private final class Listener implements WebSocket.Listener {
        private final StringBuilder fragmented = new StringBuilder();

        @Override
        public void onOpen(WebSocket webSocket) {
            onConnected(webSocket);
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            fragmented.append(data);
            if (last) {
                try {
                    ReplicaService.this.onText(fragmented.toString());
                } catch (RuntimeException exception) {
                    failConnection("Mensagem recebida inválida: " + exception.getMessage());
                }
                fragmented.setLength(0);
            }
            webSocket.request(1);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            socket = null;
            log("DESLIGADO", reason);
            scheduleReconnect();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            log("ERRO", error.getMessage());
            // Erros de rede nem sempre chegam a onClose; garantir a religação.
            socket = null;
            scheduleReconnect();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        if (args.length < 3 || args.length > 4) {
            throw new IllegalArgumentException(
                    "Uso: ReplicaService <id> <ws://host:porto> <quotaBytes> [token]");
        }
        ReplicaService service = new ReplicaService(args[0], URI.create(args[1]),
                Long.parseLong(args[2]), args.length == 4 ? args[3] : null);
        Runtime.getRuntime().addShutdownHook(new Thread(service::close));
        service.start();
        new java.util.concurrent.CountDownLatch(1).await();
    }
}
