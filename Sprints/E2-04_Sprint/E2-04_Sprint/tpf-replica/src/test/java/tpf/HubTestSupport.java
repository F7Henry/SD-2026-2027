package tpf;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

final class HubTestSupport implements AutoCloseable {
    final BlockingQueue<String> hubEvents = new LinkedBlockingQueue<>();
    final PubSubHub hub;
    final URI uri;

    HubTestSupport(Path replicasFile, java.util.function.BiConsumer<String, String> receiver)
            throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        hub = new PubSubHub(port, replicasFile, receiver, hubEvents::offer);
        hub.start();
        String started = hubEvents.poll(5, TimeUnit.SECONDS);
        if (started == null || !started.startsWith("HUB-PRONTO")) {
            throw new IllegalStateException("Hub não abriu uma porta de escuta");
        }
        uri = URI.create("ws://127.0.0.1:" + port);
    }

    Client connect() throws Exception {
        Client client = new Client(uri);
        if (!client.connectBlocking(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Cliente WebSocket não conseguiu ligar ao hub");
        }
        return client;
    }

    Authentication register(String id, String token) throws Exception {
        KeyPair keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Client client = connect();
        client.sendAndWait("OLA;" + id + ";"
                + Base64.getEncoder().encodeToString(keys.getPublic().getEncoded())
                + ";" + token);
        String challenge = client.next();
        String nonce = challenge.substring("DESAFIO;".length());
        String proof = sign(keys, id, nonce);
        client.sendAndWait("PROVA;" + id + ";" + proof);
        if (!client.next().equals("AUTENTICADA;" + id)) {
            throw new AssertionError("A réplica não foi autenticada");
        }
        return new Authentication(client, keys, proof);
    }

    static String sign(KeyPair keys, String id, String nonce) throws Exception {
        Signature signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(("tpf-registo|" + id + "|" + nonce)
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(signer.sign());
    }

    @Override
    public void close() throws Exception {
        try {
            hub.stop(1_000);
        } finally {
            hubEvents.clear();
        }
    }

    record Authentication(Client client, KeyPair keys, String proof) {
    }

    static final class Client extends WebSocketClient {
        private final BlockingQueue<String> messages = new LinkedBlockingQueue<>();

        private Client(URI uri) {
            super(uri);
        }

        @Override
        public void onOpen(ServerHandshake handshake) {
        }

        @Override
        public void onMessage(String message) {
            messages.offer(message);
        }

        @Override
        public void onClose(int code, String reason, boolean remote) {
            messages.offer("CLOSE;" + code + ";" + reason);
        }

        @Override
        public void onError(Exception exception) {
            messages.offer("ERROR;" + exception.getMessage());
        }

        String next() throws InterruptedException {
            String message = messages.poll(5, TimeUnit.SECONDS);
            if (message == null) {
                throw new AssertionError("Timeout à espera de mensagem WebSocket");
            }
            return message;
        }

        void sendAndWait(String message) {
            send(message);
        }

    }
}
