package io.github.x12o4.raft.net;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TickerTest {

    @Test
    void postsTicksToTheLoop()
            throws InterruptedException {
        try (EventLoop loop = new EventLoop()) {
            CountDownLatch tenTicks = new CountDownLatch(10);

            try (Ticker ticker = new Ticker(loop, () -> {
                tenTicks.countDown();
            }, 5)) {
                assertTrue(tenTicks.await(2, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void tickRunsOnEventLoopThread() throws InterruptedException {
        try (EventLoop loop = new EventLoop()) {
            CountDownLatch ticked = new CountDownLatch(1);
            AtomicReference<String> threadName = new AtomicReference<>();

            try (Ticker ticker = new Ticker(loop, () -> {
                threadName.set(Thread.currentThread().getName());
                ticked.countDown();
            }, 5)) {
                assertTrue(ticked.await(2, TimeUnit.SECONDS));
            }

            assertEquals("raft-event-loop", threadName.get());
        }
    }

    @Test
    void noTicksRunAfterTickerIsClosed() throws Exception {
        try (EventLoop loop = new EventLoop()) {
            CountDownLatch ticked = new CountDownLatch(1);
            AtomicInteger ticks = new AtomicInteger();
            Ticker ticker = new Ticker(loop, () -> {
                ticks.incrementAndGet();
                ticked.countDown();
            }, 5);

            assertTrue(ticked.await(2, TimeUnit.SECONDS));
            ticker.close();
            loop.call(() -> null).get(2, TimeUnit.SECONDS);
            int ticksAfterClose = ticks.get();

            Thread.sleep(50);

            assertEquals(ticksAfterClose, ticks.get());
        }
    }
}
