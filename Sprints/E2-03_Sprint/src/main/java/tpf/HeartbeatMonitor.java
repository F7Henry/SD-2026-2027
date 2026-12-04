package tpf;

import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically applies heartbeat age thresholds to the shared replica registry.
 */
public final class HeartbeatMonitor implements AutoCloseable {
    private final ReplicaRegistry registry;
    private final ScheduledExecutorService scheduler;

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

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
