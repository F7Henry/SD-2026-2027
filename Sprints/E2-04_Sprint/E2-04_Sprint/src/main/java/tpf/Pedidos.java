package tpf;

import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * Associa respostas das réplicas (DATA, POSSE, INVENTARIO) ao pedido que as
 * originou, através do campo &lt;pedido&gt;.
 *
 * <p>Os identificadores têm um prefixo aleatório por arranque do líder, para que
 * respostas a pedidos de um líder anterior nunca sejam confundidas. Uma resposta
 * sem pedido pendente (atrasada, duplicada ou de uma réplica que não foi
 * interrogada) é descartada. Não usa locks: as respostas chegam nas threads do
 * hub enquanto quem pediu espera noutra thread.</p>
 */
public final class Pedidos {
    private final String prefixo;
    private final AtomicLong sequencia = new AtomicLong();
    private final Map<String, Pendente> pendentes = new ConcurrentHashMap<>();

    public Pedidos() {
        byte[] aleatorio = new byte[3];
        new SecureRandom().nextBytes(aleatorio);
        this.prefixo = "p" + HexFormat.of().formatHex(aleatorio) + "-";
    }

    public String novo() {
        return prefixo + sequencia.incrementAndGet();
    }

    /**
     * Espera uma única resposta do tipo indicado, vinda da réplica indicada, até
     * {@code timeoutMs}. O futuro falha com TimeoutException se não chegar.
     */
    public <T> CompletableFuture<T> esperar(String pedido, String replica, Class<T> tipo,
                                            long timeoutMs) {
        Objects.requireNonNull(replica, "replica");
        CompletableFuture<T> futuro = new CompletableFuture<>();
        pendentes.put(pedido, new Pendente(replica, (id, mensagem) -> {
            if (tipo.isInstance(mensagem)) {
                futuro.complete(tipo.cast(mensagem));
            }
        }));
        futuro.orTimeout(timeoutMs, TimeUnit.MILLISECONDS)
                .whenComplete((ignored, failure) -> pendentes.remove(pedido));
        return futuro;
    }

    /** Aceita várias respostas ao mesmo pedido (difusão), até {@link #cancelar}. */
    public void ouvir(String pedido, BiConsumer<String, Object> ouvinte) {
        pendentes.put(pedido, new Pendente(null, ouvinte));
    }

    public void cancelar(String pedido) {
        pendentes.remove(pedido);
    }

    /**
     * Entrega uma resposta. Devolve false se não havia pedido pendente ou se a
     * resposta veio de uma réplica a quem o pedido não foi feito.
     */
    public boolean entregar(String pedido, String replica, Object mensagem) {
        Pendente pendente = pendentes.get(pedido);
        if (pendente == null || (pendente.replica != null && !pendente.replica.equals(replica))) {
            return false;
        }
        pendente.ouvinte.accept(replica, mensagem);
        return true;
    }

    private record Pendente(String replica, BiConsumer<String, Object> ouvinte) {
    }
}
