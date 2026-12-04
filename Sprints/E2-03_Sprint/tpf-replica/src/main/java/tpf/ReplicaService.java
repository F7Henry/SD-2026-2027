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

/**
 * Volunteer replica: Ed25519 registration, heartbeats, inventory and durable
 * storage of ciphertext-only chunks.
 */
public final class ReplicaService implements AutoCloseable {
    private final String id;
    private final URI hubUri;
    private final long quota;
    private final Path dataDirectory;
    private final Path chunksDirectory;
    private final Path eventsPath;
    private final Path registeredMarker;
    private final PrivateKey privateKey;
    private final PublicKey publicKey;
    private final String firstRegistrationToken;
    private final HttpClient client = HttpClient.newHttpClient();
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean reconnectScheduled = new AtomicBoolean();
    private volatile WebSocket socket;
    private volatile long used;
    private volatile long reconnectDelay = Wire.BACKOFF_MIN_MS;
    private volatile boolean closed;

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
        this.eventsPath = rootDirectory.resolve("eventos-" + id + ".txt");
        this.registeredMarker = dataDirectory.resolve("registada");
        KeyPair keys = loadOrCreateKeys(dataDirectory);
        this.privateKey = keys.getPrivate();
        this.publicKey = keys.getPublic();
        this.used = calculateUsed();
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
        socket = webSocket;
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
                send("SUB;tpf-r-" + id);
                send("SUB;tpf-ctl");
                publishToLeader("INVENTARIO;" + id + ";" + String.join(",", chunkIds()));
            } catch (IOException exception) {
                log("ERRO", "Não foi possível gravar o estado de registo: "
                        + exception.getMessage());
            }
        } else if (text.startsWith("PUB;tpf-r-" + id + ";")) {
            handleStore(text.substring(("PUB;tpf-r-" + id + ";").length()));
        } else if (text.startsWith("PUB;")) {
            log("ERRO", "Mensagem recebida num tópico inesperado");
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
            boolean binaryExists = Files.exists(binaryPath);
            boolean headerExists = Files.exists(headerPath);
            if (binaryExists) {
                byte[] existing = Files.readAllBytes(binaryPath);
                if (!sha256Hex(existing).equals(chunkId)
                        || !MessageDigest.isEqual(existing, ciphertext)) {
                    log("ERRO", "Chunk existente corrompido " + chunkId);
                    return;
                }
            }
            if (binaryExists && headerExists) {
                if (!MessageDigest.isEqual(Files.readAllBytes(headerPath), header)) {
                    log("ERRO", "Header existente divergente " + chunkId);
                    return;
                }
                publishAck(chunkId);
                log("STORE", chunkId + " duplicado");
                return;
            }
            long additionalBytes = binaryExists ? 0 : ciphertext.length;
            if (Math.addExact(used, additionalBytes) > quota) {
                log("QUOTA", chunkId);
                return;
            }
            if (!sha256Hex(ciphertext).equals(chunkId)) {
                log("ERRO", "Hash inválido em STORE " + chunkId);
                return;
            }
            Files.createDirectories(chunksDirectory);
            if (!binaryExists) {
                atomicWrite(binaryPath, ciphertext);
            }
            if (!headerExists) {
                atomicWrite(headerPath, header);
            }
            used = calculateUsed();
            log("STORE", chunkId);
            publishAck(chunkId);
        } catch (IllegalArgumentException exception) {
            log("ERRO", "STORE inválido: " + exception.getMessage());
        } catch (IOException exception) {
            log("ERRO", "Não foi possível persistir STORE: " + exception.getMessage());
        }
    }

    private void publishAck(String chunkId) {
        publishToLeader("ACK;" + id + ";" + chunkId + ";" + chunkId);
    }

    private void sendHeartbeat() {
        if (socket != null && socket.isOutputClosed() == false) {
            publishToLeader("HB;" + id + ";" + used + ";" + quota);
        }
    }

    private void publishToLeader(String payload) {
        send("PUB;tpf-lider;" + payload);
    }

    private void send(String message) {
        WebSocket current = socket;
        if (current != null && !current.isOutputClosed()) {
            current.sendText(message, true).whenComplete((ignored, failure) -> {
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
                    .sorted().toList();
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível construir o inventário", exception);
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
        try {
            return java.util.HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception exception) {
            throw new IllegalStateException("SHA-256 indisponível", exception);
        }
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
