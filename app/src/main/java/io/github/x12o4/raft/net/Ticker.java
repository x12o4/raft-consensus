package io.github.x12o4.raft.net;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class Ticker implements AutoCloseable {

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(task -> {
                Thread thread = new Thread(task, "raft-ticker");
                thread.setDaemon(true);
                return thread;
            });

    public Ticker(EventLoop loop, Runnable onTick, long tickMillis) {
        scheduler.scheduleWithFixedDelay(
                () -> loop.execute(onTick), tickMillis, tickMillis, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
