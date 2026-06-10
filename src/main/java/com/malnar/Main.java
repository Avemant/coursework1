package com.malnar;

import com.malnar.executor.AbortPolicy;
import com.malnar.executor.CustomThreadPool;
import com.malnar.executor.NamedTask;
import com.malnar.executor.TaskRejectedException;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Demonstrates custom thread pool behaviour: normal execution, graceful shutdown, and overload rejection.
 */
public class Main {

    public static void main(String[] args) throws InterruptedException {
        demonstrateNormalExecutionAndShutdown();
        System.out.println();
        demonstrateOverloadRejection();
    }

    private static void demonstrateNormalExecutionAndShutdown() throws InterruptedException {
        System.out.println("=== Demo 1: normal execution and graceful shutdown ===");

        CustomThreadPool pool = CustomThreadPool.builder("MyPool")
                .corePoolSize(2)
                .maxPoolSize(4)
                .queueSize(5)
                .keepAliveTime(5, TimeUnit.SECONDS)
                .minSpareThreads(1)
                .rejectedHandler(new AbortPolicy())
                .build();

        CountDownLatch latch = new CountDownLatch(6);
        for (int i = 1; i <= 6; i++) {
            int taskId = i;
            pool.execute(new SleepTask("task-" + taskId, 500, latch));
        }

        Thread.sleep(1_000);
        System.out.println("[Demo] Active workers before shutdown: " + pool.getActiveWorkerCount());
        pool.shutdown();

        boolean finished = latch.await(15, TimeUnit.SECONDS);
        awaitPoolTermination(pool, 20);

        System.out.println("[Demo] All tasks finished: " + finished);
        System.out.println("[Demo] Pool size after shutdown: " + pool.getPoolSize());
    }

    private static void demonstrateOverloadRejection() throws InterruptedException {
        System.out.println("=== Demo 2: overload rejection ===");

        CustomThreadPool pool = CustomThreadPool.builder("OverloadPool")
                .corePoolSize(1)
                .maxPoolSize(1)
                .queueSize(1)
                .keepAliveTime(2, TimeUnit.SECONDS)
                .minSpareThreads(0)
                .rejectedHandler(new AbortPolicy())
                .build();

        AtomicInteger rejected = new AtomicInteger();

        pool.execute(new SleepTask("slow-task-1", 500, null));

        for (int i = 2; i <= 10; i++) {
            int taskId = i;
            try {
                pool.execute(new SleepTask("burst-task-" + taskId, 100, null));
            } catch (TaskRejectedException ex) {
                rejected.incrementAndGet();
            }
        }

        System.out.println("[Demo] Rejected tasks count: " + rejected.get());
        pool.shutdownNow();
        awaitPoolTermination(pool, 5);
        System.out.println("[Demo] Pool size after shutdownNow: " + pool.getPoolSize());
    }

    private static void awaitPoolTermination(CustomThreadPool pool, int timeoutSeconds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (pool.getPoolSize() > 0 && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
    }

    private record SleepTask(String taskName, long millis, CountDownLatch latch) implements NamedTask {

        @Override
        public String name() {
            return taskName;
        }

        @Override
        public void run() {
            System.out.println("[Task] " + taskName + " started");
            try {
                Thread.sleep(millis);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            } finally {
                if (latch != null) {
                    latch.countDown();
                }
                System.out.println("[Task] " + taskName + " finished");
            }
        }
    }
}
