package com.malnar.executor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CustomThreadPoolTest {

    private CustomThreadPool pool;

    @AfterEach
    void tearDown() {
        if (pool != null) {
            pool.shutdownNow();
        }
    }

    @Test
    void executesSubmittedTasks() throws Exception {
        pool = CustomThreadPool.builder("TestPool")
                .corePoolSize(2)
                .maxPoolSize(2)
                .queueSize(4)
                .build();

        CountDownLatch latch = new CountDownLatch(3);
        for (int i = 0; i < 3; i++) {
            pool.execute(latch::countDown);
        }

        assertTrue(latch.await(5, TimeUnit.SECONDS));
    }

    @Test
    void submitReturnsFutureResult() throws Exception {
        pool = CustomThreadPool.builder("FuturePool")
                .corePoolSize(1)
                .maxPoolSize(1)
                .queueSize(2)
                .build();

        Callable<Integer> callable = () -> 42;
        Future<Integer> future = pool.submit(callable);

        assertEquals(42, future.get(3, TimeUnit.SECONDS));
    }

    @Test
    void rejectsTasksWhenOverloaded() throws Exception {
        pool = CustomThreadPool.builder("RejectPool")
                .corePoolSize(1)
                .maxPoolSize(1)
                .queueSize(1)
                .rejectedHandler(new AbortPolicy())
                .build();

        CountDownLatch blocker = new CountDownLatch(1);
        pool.execute(() -> {
            try {
                blocker.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });
        pool.execute(() -> {
        });

        assertThrows(TaskRejectedException.class, () -> pool.execute(() -> {
        }));

        blocker.countDown();
    }

    @Test
    void callerRunsPolicyExecutesInSubmitterThread() throws Exception {
        pool = CustomThreadPool.builder("CallerRunsPool")
                .corePoolSize(1)
                .maxPoolSize(1)
                .queueSize(1)
                .rejectedHandler(new CallerRunsPolicy())
                .build();

        CountDownLatch blocker = new CountDownLatch(1);
        AtomicInteger executed = new AtomicInteger();

        pool.execute(() -> {
            try {
                blocker.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });
        pool.execute(() -> {
        });

        Thread submitter = new Thread(() -> pool.execute(executed::incrementAndGet));
        submitter.start();
        submitter.join(5_000);

        blocker.countDown();

        assertEquals(1, executed.get());
    }

    @Test
    void shutdownWaitsForQueuedTasks() throws Exception {
        pool = CustomThreadPool.builder("ShutdownPool")
                .corePoolSize(1)
                .maxPoolSize(1)
                .queueSize(4)
                .build();

        List<Integer> order = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(2);

        pool.execute(() -> {
            sleepQuietly(200);
            synchronized (order) {
                order.add(1);
            }
            latch.countDown();
        });
        pool.execute(() -> {
            synchronized (order) {
                order.add(2);
            }
            latch.countDown();
        });

        pool.shutdown();
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2), order);
    }

    @Test
    void scalesUpToMaxPoolSizeUnderLoad() throws Exception {
        pool = CustomThreadPool.builder("ScalePool")
                .corePoolSize(1)
                .maxPoolSize(3)
                .queueSize(1)
                .minSpareThreads(0)
                .build();

        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(3);

        for (int i = 0; i < 3; i++) {
            pool.execute(() -> {
                try {
                    start.await(5, TimeUnit.SECONDS);
                    sleepQuietly(100);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }

        Thread.sleep(300);
        assertTrue(pool.getPoolSize() >= 2);

        start.countDown();
        assertTrue(done.await(5, TimeUnit.SECONDS));
    }

    @Test
    void executeAfterShutdownThrows() {
        pool = CustomThreadPool.builder("ClosedPool")
                .corePoolSize(1)
                .maxPoolSize(1)
                .queueSize(1)
                .build();

        pool.shutdown();

        assertThrows(IllegalStateException.class, () -> pool.execute(() -> {
        }));
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
