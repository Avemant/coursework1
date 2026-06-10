package com.malnar.executor;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Worker thread bound to a dedicated task queue.
 */
final class Worker implements Runnable {

    private final CustomThreadPool pool;
    private final BlockingQueue<Runnable> queue;
    private final int queueId;
    private final long keepAliveNanos;

    private volatile Thread thread;
    private volatile boolean waiting;

    Worker(CustomThreadPool pool, BlockingQueue<Runnable> queue, int queueId, long keepAliveNanos) {
        this.pool = pool;
        this.queue = queue;
        this.queueId = queueId;
        this.keepAliveNanos = keepAliveNanos;
    }

    void bindThread(Thread thread) {
        this.thread = thread;
    }

    Thread thread() {
        return thread;
    }

    int queueId() {
        return queueId;
    }

    BlockingQueue<Runnable> queue() {
        return queue;
    }

    @Override
    public void run() {
        String threadName = Thread.currentThread().getName();

        try {
            while (true) {
                if (pool.isShutdownNow()) {
                    break;
                }

                markWaiting();
                Runnable task = queue.poll(keepAliveNanos, TimeUnit.NANOSECONDS);
                markActive();

                if (task == null) {
                    if (pool.tryExitWorker(this)) {
                        PoolLogger.logIdleTimeout(threadName);
                        break;
                    }
                    continue;
                }

                if (pool.isShutdownNow()) {
                    if (!queue.offer(task)) {
                        pool.discardTask(task);
                    }
                    break;
                }

                if (task == CustomThreadPool.SHUTDOWN_SENTINEL) {
                    break;
                }

                PoolLogger.logTaskExecution(threadName, PoolLogger.describeTask(task));
                try {
                    task.run();
                } catch (RuntimeException ex) {
                    System.err.println("[Worker] " + threadName + " task failed: " + ex.getMessage());
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            if (waiting) {
                pool.workerStoppedWaiting(this);
            }
            PoolLogger.logThreadTerminated(threadName);
            pool.workerTerminated(this);
        }
    }

    private void markWaiting() {
        if (!waiting) {
            waiting = true;
            pool.workerStartedWaiting(this);
        }
    }

    private void markActive() {
        if (waiting) {
            waiting = false;
            pool.workerStoppedWaiting(this);
        }
    }
}
