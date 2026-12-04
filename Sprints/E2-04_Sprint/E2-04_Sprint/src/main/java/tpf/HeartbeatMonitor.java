package tpf;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Aplica periodicamente os limites SUSPEITA_MS/MORTA_MS ao registo de réplicas
 * e mede, por réplica, o tempo de resposta usado para escolher a fonte de um FETCH.
 *
 * <p>Tempo de resposta = média exponencial (EWMA, peso 0,3) de dois tipos de
 * amostra: o atraso de cada heartbeat face ao período esperado
 * (|intervalo − PERIODO_HB_MS|) e, quando existe, a latência medida de
 * respostas DATA/POSSE. Uma réplica que nunca respondeu fica no fim.</p>
 */
public final class HeartbeatMonitor implements AutoCloseable {
    private static final double PESO = 0.3;

    private final ReplicaRegistry registry;
    private final ScheduledExecutorService scheduler;
    private final Map<String, Medida> medidas = new ConcurrentHashMap<>();

    public HeartbeatMonitor(ReplicaRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "tpf-heartbeat-monitor");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleAtFixedRate(
                () -> registry.atualizarEstados(System.currentTimeMillis()),
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    /** Chamado a cada HB recebido. */
    public void registarHeartbeat(String id, long agoraMs) {
        medidas.compute(id, (ignored, atual) -> {
            Medida medida = atual == null ? new Medida() : atual;
            if (medida.ultimoHb > 0) {
                double atraso = Math.abs((agoraMs - medida.ultimoHb) - Wire.PERIODO_HB_MS);
                medida.amostra(atraso);
            }
            medida.ultimoHb = agoraMs;
            return medida;
        });
    }

    /** Latência observada de um pedido (FETCH→DATA, POSSE?→POSSE). */
    public void registarResposta(String id, long latenciaMs) {
        medidas.computeIfAbsent(id, ignored -> new Medida()).amostra(latenciaMs);
    }

    /** Tempo de resposta estimado; {@link Double#MAX_VALUE} se ainda não há amostras. */
    public double tempoResposta(String id) {
        Medida medida = medidas.get(id);
        return medida == null || medida.ewma < 0 ? Double.MAX_VALUE : medida.ewma;
    }

    /** Ordena réplicas da mais rápida para a mais lenta. */
    public List<String> ordenar(List<String> ids) {
        return ids.stream()
                .sorted(Comparator.comparingDouble(this::tempoResposta)
                        .thenComparing(Comparator.naturalOrder()))
                .toList();
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }

    private static final class Medida {
        private long ultimoHb;
        private double ewma = -1;

        private synchronized void amostra(double valor) {
            ewma = ewma < 0 ? valor : PESO * valor + (1 - PESO) * ewma;
        }
    }
}
