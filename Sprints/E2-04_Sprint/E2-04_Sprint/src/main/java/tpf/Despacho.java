package tpf;

import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Ponto de entrada, no líder, das mensagens publicadas pelas réplicas em
 * tpf-lider. O hub entrega cada mensagem com o id autenticado da ligação.
 *
 * <p>Todas as respostas que trazem o campo &lt;replica&gt; (HB, INVENTARIO, DATA,
 * POSSE) só são aceites se esse campo coincidir com o id autenticado. O ACK é
 * validado pelo {@link ReplicationCoordinator}, que regista ACK-REJEITADO.</p>
 */
public final class Despacho {
    private final ReplicationCoordinator coordinator;
    private final ReplicaRegistry registry;
    private final HeartbeatMonitor monitor;
    private final Pedidos pedidos;
    private final Consumer<String> eventos;
    private volatile Reconciler reconciler;
    private volatile BiConsumer<String, Wire.Manifesto> coletorManifestos;

    public Despacho(ReplicationCoordinator coordinator, ReplicaRegistry registry,
                    HeartbeatMonitor monitor, Pedidos pedidos, Consumer<String> eventos) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.monitor = monitor;
        this.pedidos = Objects.requireNonNull(pedidos, "pedidos");
        this.eventos = Objects.requireNonNull(eventos, "eventos");
    }

    public void setReconciler(Reconciler reconciler) {
        this.reconciler = reconciler;
    }

    /** Durante a recuperação total, recebe as respostas MANIFESTO (null para desligar). */
    public void setColetorManifestos(BiConsumer<String, Wire.Manifesto> coletor) {
        this.coletorManifestos = coletor;
    }

    public void receber(String idAutenticado, String mensagem) {
        String tipo = Wire.tipo(mensagem);
        try {
            switch (tipo) {
                case "HB" -> heartbeat(idAutenticado, mensagem);
                case "ACK" -> coordinator.onReplicaMessage(idAutenticado, mensagem);
                case "INVENTARIO" -> inventario(idAutenticado, Wire.Inventario.decode(mensagem));
                case "DATA" -> {
                    Wire.Data data = Wire.Data.decode(mensagem);
                    if (mesmoId(idAutenticado, data.replica(), tipo)) {
                        resposta(data.pedido(), idAutenticado, data, tipo);
                    }
                }
                case "POSSE" -> {
                    Wire.Posse posse = Wire.Posse.decode(mensagem);
                    if (mesmoId(idAutenticado, posse.replica(), tipo)) {
                        resposta(posse.pedido(), idAutenticado, posse, tipo);
                    }
                }
                case "MANIFESTO" -> {
                    BiConsumer<String, Wire.Manifesto> coletor = coletorManifestos;
                    if (coletor != null) {
                        coletor.accept(idAutenticado, Wire.Manifesto.decode(mensagem));
                    }
                }
                default -> eventos.accept("ERRO " + idAutenticado + " tipo desconhecido " + tipo);
            }
        } catch (RuntimeException exception) {
            // Uma exceção aqui chegaria ao hub, que desligaria a réplica.
            eventos.accept("ERRO " + idAutenticado + " " + tipo + " inválido: "
                    + exception.getMessage());
        }
    }

    private void heartbeat(String id, String mensagem) {
        String[] f = mensagem.split(";", -1);
        if ((f.length != 4 && f.length != 5) || !mesmoId(id, f[1], "HB")) {
            if (f.length != 4 && f.length != 5) {
                eventos.accept("ERRO " + id + " HB inválido");
            }
            return;
        }
        long agora = System.currentTimeMillis();
        long versao = f.length == 5 ? Long.parseLong(f[4]) : -1;
        registry.onHeartbeat(id, Long.parseLong(f[2]), Long.parseLong(f[3]), versao, agora);
        if (monitor != null) {
            monitor.registarHeartbeat(id, agora);
        }
    }

    private void inventario(String id, Wire.Inventario inventario) {
        if (!mesmoId(id, inventario.replica(), "INVENTARIO")) {
            return;
        }
        if (!Wire.PEDIDO_ESPONTANEO.equals(inventario.pedido())) {
            pedidos.entregar(inventario.pedido(), id, inventario);
        }
        Reconciler atual = reconciler;
        if (atual != null) {
            atual.onInventario(id, inventario.chunkIds());
        }
    }

    private void resposta(String pedido, String id, Object mensagem, String tipo) {
        if (!pedidos.entregar(pedido, id, mensagem)) {
            eventos.accept("RESPOSTA-DESCARTADA;" + tipo + ";" + id + ";" + pedido);
        }
    }

    private boolean mesmoId(String autenticado, String campo, String tipo) {
        if (!autenticado.equals(campo)) {
            eventos.accept("ERRO " + autenticado + " " + tipo + " com id divergente (" + campo
                    + ")");
            return false;
        }
        return true;
    }
}
