package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * WebSocket pub/sub hub. The leader consumes authenticated replica messages
 * in-process; only directed STORE commands travel over the network.
 */
public final class PubSubHub extends WebSocketServer implements Lider.Transporte {
    private final Path replicasPath;
    private final BiConsumer<String, String> leaderReceiver;
    private final Consumer<String> eventSink;
    private final SecureRandom random = new SecureRandom();
    private final Map<WebSocket, ConnectionState> connections = new ConcurrentHashMap<>();
    private final Map<String, PublicKey> replicas = new ConcurrentHashMap<>();
    private final Map<String, String> replicaKeyText = new ConcurrentHashMap<>();
    private final Map<String, WebSocket> authenticatedConnections = new ConcurrentHashMap<>();
    private final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();
    private final Map<String, Long> tokens = new ConcurrentHashMap<>();
    /** Chamado (id, tópico) depois de uma subscrição aceite. */
    private volatile BiConsumer<String, String> ouvinteSubscricao = (id, topico) -> { };

    public PubSubHub(int port, Path replicasPath,
                     BiConsumer<String, String> leaderReceiver, Consumer<String> eventSink) {
        super(new InetSocketAddress(port));
        this.replicasPath = Objects.requireNonNull(replicasPath, "replicasPath");
        this.leaderReceiver = Objects.requireNonNull(leaderReceiver, "leaderReceiver");
        this.eventSink = Objects.requireNonNull(eventSink, "eventSink");
        loadReplicas();
    }

    public String gerarToken() {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        String token = java.util.HexFormat.of().formatHex(bytes);
        tokens.put(token, System.currentTimeMillis());
        return token;
    }

    @Override
    public void publish(String topic, String message) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(message, "message");
        Set<WebSocket> subscribers = subscricoes.get(topic);
        if (subscribers == null) {
            return;
        }
        String frame = "PUB;" + topic + ";" + message;
        for (WebSocket subscriber : Set.copyOf(subscribers)) {
            if (subscriber.isOpen()) {
                subscriber.send(frame);
            }
        }
    }

    @Override
    public void iniciar() {
        start();
    }

    @Override
    public void setOuvinteSubscricao(BiConsumer<String, String> ouvinte) {
        this.ouvinteSubscricao = Objects.requireNonNull(ouvinte, "ouvinte");
    }

    /** Ids das réplicas com uma ligação autenticada aberta neste momento. */
    @Override
    public Set<String> autenticadas() {
        return Set.copyOf(authenticatedConnections.keySet());
    }

    @Override
    public Set<String> replicaIds() {
        return Set.copyOf(replicas.keySet());
    }

    public boolean removerReplica(String id) {
        synchronized (replicas) {
            PublicKey removedKey = replicas.remove(id);
            String removedKeyText = replicaKeyText.remove(id);
            if (removedKey == null) {
                return false;
            }
            try {
                persistReplicas();
            } catch (RuntimeException exception) {
                replicas.put(id, removedKey);
                replicaKeyText.put(id, removedKeyText);
                throw exception;
            }
        }
        WebSocket connection = authenticatedConnections.remove(id);
        if (connection != null) {
            disconnect(connection, "Réplica revogada");
        }
        return true;
    }

    @Override
    public void onOpen(WebSocket connection, ClientHandshake handshake) {
        connections.put(connection, new ConnectionState());
    }

    @Override
    public void onClose(WebSocket connection, int code, String reason, boolean remote) {
        ConnectionState state = connections.remove(connection);
        if (state != null) {
            state.subscriptions.forEach(topic -> removeSubscription(topic, connection));
            if (state.id != null) {
                authenticatedConnections.remove(state.id, connection);
            }
        }
    }

    @Override
    public void onMessage(WebSocket connection, String message) {
        ConnectionState state = connections.get(connection);
        if (state == null) {
            disconnect(connection, "Ligação sem estado");
            return;
        }
        try {
            if (state.phase == Phase.NOVA) {
                beginAuthentication(state, connection, message);
            } else if (state.phase == Phase.DESAFIADA) {
                finishAuthentication(state, connection, message);
            } else {
                handleAuthenticated(state, connection, message);
            }
        } catch (RuntimeException exception) {
            error(state.id, exception.getMessage());
            disconnect(connection, "Protocolo inválido");
        }
    }

    @Override
    public void onError(WebSocket connection, Exception exception) {
        error(connection == null ? null : idFor(connection), "WebSocket: " + exception.getMessage());
    }

    @Override
    public void onStart() {
        eventSink.accept("HUB-PRONTO " + getAddress());
    }

    public boolean verificarProva(PublicKey key, String id, String nonceB64,
                                 String signatureB64) {
        try {
            Signature signature = Signature.getInstance("Ed25519");
            signature.initVerify(key);
            signature.update(("tpf-registo|" + id + "|" + nonceB64)
                    .getBytes(StandardCharsets.UTF_8));
            return signature.verify(Base64.getDecoder().decode(signatureB64));
        } catch (Exception exception) {
            return false;
        }
    }

    private void beginAuthentication(ConnectionState state, WebSocket connection,
                                     String message) {
        String[] fields = message.split(";", -1);
        if (fields.length < 2 || !fields[0].equals("OLA")) {
            throw new IllegalArgumentException("Esperado OLA");
        }
        String id = fields[1];
        if (!id.matches("[A-Za-z0-9._-]{1,64}")) {
            throw new IllegalArgumentException("Id inválido");
        }
        state.id = id;
        PublicKey publicKey;
        if (replicas.containsKey(id)) {
            if (fields.length != 2) {
                throw new IllegalArgumentException("Réplica registada deve enviar OLA;id");
            }
            publicKey = replicas.get(id);
            state.publicKeyText = replicaKeyText.get(id);
        } else {
            if (fields.length != 4) {
                throw new IllegalArgumentException("Primeiro registo exige chave e token");
            }
            state.publicKeyText = fields[2];
            state.token = fields[3];
            publicKey = decodePublicKey(fields[2]);
            if (!tokenAvailable(state.token)) {
                throw new IllegalArgumentException("Token inválido, expirado ou utilizado");
            }
        }
        state.publicKey = publicKey;
        byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        state.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        state.phase = Phase.DESAFIADA;
        connection.send("DESAFIO;" + state.nonceB64);
    }

    private void finishAuthentication(ConnectionState state, WebSocket connection,
                                      String message) {
        String[] fields = message.split(";", -1);
        if (fields.length != 3 || !fields[0].equals("PROVA")
                || !state.id.equals(fields[1])) {
            throw new IllegalArgumentException("PROVA fora de ordem ou com id inválido");
        }
        if (!verificarProva(state.publicKey, state.id, state.nonceB64, fields[2])) {
            throw new IllegalArgumentException("Assinatura Ed25519 inválida");
        }
        state.nonceB64 = null;

        synchronized (replicas) {
            if (state.token != null) {
                if (replicas.containsKey(state.id)) {
                    throw new IllegalArgumentException("Id registado durante a autenticação");
                }
                if (!tokenAvailable(state.token)) {
                    throw new IllegalArgumentException("Token expirado ou já utilizado");
                }
                replicas.put(state.id, state.publicKey);
                replicaKeyText.put(state.id, state.publicKeyText);
                try {
                    persistReplicas();
                } catch (RuntimeException exception) {
                    replicas.remove(state.id);
                    replicaKeyText.remove(state.id);
                    throw exception;
                }
                tokens.remove(state.token);
            }
        }
        state.phase = Phase.AUTENTICADA;
        WebSocket previous = authenticatedConnections.put(state.id, connection);
        if (previous != null && previous != connection) {
            disconnect(previous, "Sessão substituída");
        }
        connection.send("AUTENTICADA;" + state.id);
        eventSink.accept("REPLICA-AUTENTICADA " + state.id);
    }

    private void handleAuthenticated(ConnectionState state, WebSocket connection,
                                    String message) {
        String[] fields = message.split(";", 3);
        if (fields.length < 2) {
            throw new IllegalArgumentException("Mensagem incompleta");
        }
        switch (fields[0]) {
            case "SUB" -> {
                if (fields.length != 2) {
                    throw new IllegalArgumentException("SUB inválida");
                }
                String ownTopic = "tpf-r-" + state.id;
                if (!fields[1].equals(ownTopic) && !fields[1].equals("tpf-ctl")) {
                    throw new IllegalArgumentException("Subscrição não autorizada");
                }
                subscricoes.computeIfAbsent(fields[1], ignored -> ConcurrentHashMap.newKeySet())
                        .add(connection);
                state.subscriptions.add(fields[1]);
                ouvinteSubscricao.accept(state.id, fields[1]);
            }
            case "PUB" -> {
                if (fields.length != 3 || !fields[1].equals("tpf-lider")) {
                    throw new IllegalArgumentException("Publicação não autorizada");
                }
                leaderReceiver.accept(state.id, fields[2]);
            }
            default -> throw new IllegalArgumentException("Comando desconhecido");
        }
    }

    private boolean tokenAvailable(String token) {
        Long issuedAt = tokens.get(token);
        return issuedAt != null && System.currentTimeMillis() - issuedAt < Wire.TOKEN_VALIDADE_MS;
    }

    private static PublicKey decodePublicKey(String encoded) {
        try {
            byte[] bytes = Base64.getDecoder().decode(encoded);
            return KeyFactory.getInstance("Ed25519")
                    .generatePublic(new X509EncodedKeySpec(bytes));
        } catch (Exception exception) {
            throw new IllegalArgumentException("Chave pública Ed25519 inválida", exception);
        }
    }

    private void loadReplicas() {
        if (!Files.exists(replicasPath)) {
            return;
        }
        try {
            for (String line : Files.readAllLines(replicasPath, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                String[] fields = line.split(";", -1);
                if (fields.length != 2 || !fields[0].matches("[A-Za-z0-9._-]{1,64}")) {
                    throw new IllegalStateException("Linha inválida em replicas.txt");
                }
                replicas.put(fields[0], decodePublicKey(fields[1]));
                replicaKeyText.put(fields[0], fields[1]);
            }
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível ler " + replicasPath, exception);
        }
    }

    private void persistReplicas() {
        Path absolute = replicasPath.toAbsolutePath();
        Path parent = absolute.getParent();
        Path temporary = absolute.resolveSibling(absolute.getFileName() + ".tmp");
        try {
            if (parent != null) {
                Files.createDirectories(parent);
            }
            List<String> lines = replicaKeyText.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .map(entry -> entry.getKey() + ";" + entry.getValue()).toList();
            Files.write(temporary, lines, StandardCharsets.UTF_8);
            Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException exception) {
            throw new IllegalStateException("Não foi possível atualizar replicas.txt", exception);
        }
    }

    private void removeSubscription(String topic, WebSocket connection) {
        Set<WebSocket> subscribers = subscricoes.get(topic);
        if (subscribers != null) {
            subscribers.remove(connection);
            if (subscribers.isEmpty()) {
                subscricoes.remove(topic, subscribers);
            }
        }
    }

    private String idFor(WebSocket connection) {
        ConnectionState state = connections.get(connection);
        return state == null ? null : state.id;
    }

    private void disconnect(WebSocket connection, String reason) {
        if (connection != null && connection.isOpen()) {
            connection.close(1008, reason);
        }
    }

    private void error(String id, String message) {
        eventSink.accept("ERRO " + (id == null ? "desconhecido" : id) + " "
                + (message == null ? "erro de protocolo" : message));
    }

    private enum Phase {
        NOVA, DESAFIADA, AUTENTICADA
    }

    private static final class ConnectionState {
        private Phase phase = Phase.NOVA;
        private String id;
        private String token;
        private String publicKeyText;
        private String nonceB64;
        private PublicKey publicKey;
        private final Set<String> subscriptions = ConcurrentHashMap.newKeySet();
    }
}
