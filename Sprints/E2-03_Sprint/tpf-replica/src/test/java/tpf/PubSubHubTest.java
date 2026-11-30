package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PubSubHubTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void tokenIsConsumedOnlyAfterValidProofAndCannotBeReused() throws Exception {
        Path replicasFile = temporaryDirectory.resolve("replicas.txt");
        try (HubTestSupport fixture = new HubTestSupport(replicasFile, (id, message) -> { })) {
            String token = fixture.hub.gerarToken();
            var registered = fixture.register("replica-one", token);
            assertEquals(1, Files.readAllLines(replicasFile).size());

            var attackerKeys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            HubTestSupport.Client attacker = fixture.connect();
            attacker.sendAndWait("OLA;replica-two;"
                    + Base64.getEncoder().encodeToString(attackerKeys.getPublic().getEncoded())
                    + ";" + token);
            assertTrue(attacker.next().startsWith("CLOSE;"));
            assertEquals(1, Files.readAllLines(replicasFile).size());
            registered.client().close();
        }
    }

    @Test
    void invalidProofDoesNotRegisterReplicaOrConsumeToken() throws Exception {
        Path replicasFile = temporaryDirectory.resolve("replicas.txt");
        try (HubTestSupport fixture = new HubTestSupport(replicasFile, (id, message) -> { })) {
            String token = fixture.hub.gerarToken();
            var legitimate = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            var attacker = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            HubTestSupport.Client client = fixture.connect();
            client.sendAndWait("OLA;replica-one;"
                    + Base64.getEncoder().encodeToString(legitimate.getPublic().getEncoded())
                    + ";" + token);
            String challenge = client.next().substring("DESAFIO;".length());
            client.sendAndWait("PROVA;replica-one;"
                    + HubTestSupport.sign(attacker, "replica-one", challenge));
            assertTrue(client.next().startsWith("CLOSE;"));
            assertFalse(Files.exists(replicasFile));

            fixture.register("replica-one", token);
            assertEquals(1, Files.readAllLines(replicasFile).size());
        }
    }

    @Test
    void persistedReplicaReconnectsAfterHubRestartWithChallengeResponseOnly()
            throws Exception {
        Path replicasFile = temporaryDirectory.resolve("replicas.txt");
        HubTestSupport.Authentication registered;
        try (HubTestSupport firstHub = new HubTestSupport(replicasFile, (id, message) -> { })) {
            registered = firstHub.register("replica-one", firstHub.hub.gerarToken());
            registered.client().close();
        }

        try (HubTestSupport restartedHub = new HubTestSupport(
                replicasFile, (id, message) -> { })) {
            HubTestSupport.Client client = restartedHub.connect();
            client.sendAndWait("OLA;replica-one");
            String nonce = client.next().substring("DESAFIO;".length());
            client.sendAndWait("PROVA;replica-one;"
                    + HubTestSupport.sign(registered.keys(), "replica-one", nonce));
            assertEquals("AUTENTICADA;replica-one", client.next());
            assertEquals(1, Files.readAllLines(replicasFile).size());
            client.close();
        }
    }

    @Test
    void replayedChallengeProofAndUnauthorizedSubscriptionAreRejected() throws Exception {
        Path replicasFile = temporaryDirectory.resolve("replicas.txt");
        try (HubTestSupport fixture = new HubTestSupport(replicasFile, (id, message) -> { })) {
            var authenticated = fixture.register("replica-one", fixture.hub.gerarToken());
            HubTestSupport.Client replay = fixture.connect();
            replay.sendAndWait("OLA;replica-one");
            String freshChallenge = replay.next().substring("DESAFIO;".length());
            assertFalse(freshChallenge.isBlank());
            replay.sendAndWait("PROVA;replica-one;" + authenticated.proof());
            assertTrue(replay.next().startsWith("CLOSE;"));

            var secondSession = fixture.connect();
            secondSession.sendAndWait("OLA;replica-one");
            String nonce = secondSession.next().substring("DESAFIO;".length());
            secondSession.sendAndWait("PROVA;replica-one;"
                    + HubTestSupport.sign(authenticated.keys(), "replica-one", nonce));
            assertEquals("AUTENTICADA;replica-one", secondSession.next());
            secondSession.sendAndWait("SUB;tpf-r-replica-two");
            assertTrue(secondSession.next().startsWith("CLOSE;"));

            var publisher = fixture.connect();
            publisher.sendAndWait("OLA;replica-one");
            String publisherNonce = publisher.next().substring("DESAFIO;".length());
            publisher.sendAndWait("PROVA;replica-one;"
                    + HubTestSupport.sign(authenticated.keys(), "replica-one", publisherNonce));
            assertEquals("AUTENTICADA;replica-one", publisher.next());
            publisher.sendAndWait("PUB;tpf-r-replica-two;conteudo");
            assertTrue(publisher.next().startsWith("CLOSE;"));

            var unauthenticated = fixture.connect();
            unauthenticated.sendAndWait("SUB;tpf-r-replica-one");
            assertTrue(unauthenticated.next().startsWith("CLOSE;"));
            assertTrue(fixture.hubEvents.stream().anyMatch(event -> event.startsWith("ERRO replica-one")));
            authenticated.client().close();
        }
    }
}
