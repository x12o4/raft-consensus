package io.github.x12o4.raft.net;

import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

final class Await {
    private Await() {
    }

    static void eventually(long timeoutMillis, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (true) {
            if (condition.getAsBoolean()) {
                return;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw new AssertionError("condition not met within " + timeoutMillis + " ms");
            }
            TimeUnit.NANOSECONDS.sleep(
                    Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(10)));
        }
    }
}
