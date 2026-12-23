package io.github.x12o4.raft.net;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EventLoopTest {

    @Test
    void tasksRunInSubmissionOrderOnOneThread() throws InterruptedException {
        try (EventLoop loop = new EventLoop()) {
            List<Integer> order = new ArrayList<>();
            var threads = ConcurrentHashMap.<Thread>newKeySet();
            CountDownLatch completed = new CountDownLatch(100);

            for (int i = 0; i < 100; i++) {
                int taskNumber = i;
                loop.execute(() -> {
                    order.add(taskNumber);
                    threads.add(Thread.currentThread());
                    completed.countDown();
                });
            }

            assertTrue(completed.await(5, TimeUnit.SECONDS));
            assertEquals(1, threads.size());
            for (int i = 0; i < 100; i++) {
                assertEquals(i, order.get(i));
            }
        }
    }

    @Test
    void exceptionInTaskDoesNotPreventLaterTasks() throws InterruptedException {
        try (EventLoop loop = new EventLoop()) {
            CountDownLatch completed = new CountDownLatch(1);
            AtomicInteger ranAfterFailure = new AtomicInteger();

            loop.execute(() -> {
                throw new IllegalStateException("expected test failure");
            });
            loop.execute(() -> {
                ranAfterFailure.incrementAndGet();
                completed.countDown();
            });

            assertTrue(completed.await(5, TimeUnit.SECONDS));
            assertEquals(1, ranAfterFailure.get());
        }
    }

    @Test
    void callReturnsValueAndPropagatesFailureThroughFuture() throws Exception {
        try (EventLoop loop = new EventLoop()) {
            assertEquals("result", loop.call(() -> "result").get(5, TimeUnit.SECONDS));

            IllegalArgumentException expected = new IllegalArgumentException("expected");
            CompletableFuture<String> failed = loop.call(() -> {
                throw expected;
            });
            ExecutionException failure = assertThrows(
                    ExecutionException.class, () -> failed.get(5, TimeUnit.SECONDS));
            assertSame(expected, failure.getCause());
        }
    }

    @Test
    void closePreventsNewTasksFromRunning() throws Exception {
        EventLoop loop = new EventLoop();
        AtomicInteger executions = new AtomicInteger();
        loop.call(executions::incrementAndGet).get(5, TimeUnit.SECONDS);

        loop.close();
        loop.execute(executions::incrementAndGet);

        assertEquals(1, executions.get());
        assertTrue(loop.call(() -> "after close").isCompletedExceptionally());
        assertEquals(1, executions.get());
    }

    @Test
    void closeDrainsTasksAlreadyQueued() {
        EventLoop loop = new EventLoop();
        AtomicInteger executions = new AtomicInteger();
        for (int i = 0; i < 100; i++) {
            loop.execute(executions::incrementAndGet);
        }

        loop.close();

        assertEquals(100, executions.get());
    }
}
