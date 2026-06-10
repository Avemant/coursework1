package com.malnar.executor;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Custom thread pool with per-worker queues, Round Robin dispatch, and configurable rejection policy.
 */
public class CustomThreadPool implements CustomExecutor {

    static final Runnable SHUTDOWN_SENTINEL = () -> {
    };

    private final int corePoolSize;
    private final int maxPoolSize;
    private final int queueSize;
    private final int minSpareThreads;
    private final long keepAliveNanos;
    private final RejectedExecutionHandler rejectedHandler;
    private final ThreadFactory threadFactory;
    private final String poolName;

    private final ReentrantLock workerLock = new ReentrantLock();
    private final List<Worker> workers = new ArrayList<>();
    private final List<BlockingQueue<Runnable>> queues = new ArrayList<>();
    private final AtomicInteger roundRobinIndex = new AtomicInteger(0);
    private final AtomicInteger idleWorkers = new AtomicInteger(0);
    private final AtomicInteger activeWorkers = new AtomicInteger(0);

    private volatile boolean shutdown;
    private volatile boolean shutdownNow;

    public CustomThreadPool(
            String poolName,
            int corePoolSize,
            int maxPoolSize,
            long keepAliveTime,
            TimeUnit timeUnit,
            int queueSize,
            int minSpareThreads,
            RejectedExecutionHandler rejectedHandler,
            ThreadFactory threadFactory
    ) {
        validateParameters(corePoolSize, maxPoolSize, queueSize, minSpareThreads, keepAliveTime, timeUnit);

        this.poolName = poolName;
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.queueSize = queueSize;
        this.minSpareThreads = Math.min(minSpareThreads, maxPoolSize);
        this.keepAliveNanos = timeUnit.toNanos(keepAliveTime);
        this.rejectedHandler = rejectedHandler;
        this.threadFactory = threadFactory;

        for (int i = 0; i < corePoolSize; i++) {
            addWorker();
        }
    }

    public static Builder builder(String poolName) {
        return new Builder(poolName);
    }

    private static void validateParameters(
            int corePoolSize,
            int maxPoolSize,
            int queueSize,
            int minSpareThreads,
            long keepAliveTime,
            TimeUnit timeUnit
    ) {
        if (corePoolSize < 1) {
            throw new IllegalArgumentException("corePoolSize must be >= 1");
        }
        if (maxPoolSize < corePoolSize) {
            throw new IllegalArgumentException("maxPoolSize must be >= corePoolSize");
        }
        if (queueSize < 1) {
            throw new IllegalArgumentException("queueSize must be >= 1");
        }
        if (minSpareThreads < 0) {
            throw new IllegalArgumentException("minSpareThreads must be >= 0");
        }
        if (keepAliveTime < 0) {
            throw new IllegalArgumentException("keepAliveTime must be >= 0");
        }
        if (timeUnit == null) {
            throw new IllegalArgumentException("timeUnit must not be null");
        }
    }

    @Override
    public void execute(Runnable command) {
        if (command == null) {
            throw new NullPointerException("command");
        }
        if (isShutdown()) {
            throw new IllegalStateException("Pool is shut down");
        }

        if (isShutdownNow()) {
            rejectedHandler.rejectedExecution(command, this);
            return;
        }

        ensureMinSpareThreads();

        if (offerTask(command)) {
            return;
        }

        if (tryCreateWorkerAndOffer(command)) {
            return;
        }

        rejectedHandler.rejectedExecution(command, this);
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        if (callable == null) {
            throw new NullPointerException("callable");
        }
        FutureTask<T> futureTask = new FutureTask<>(callable) {
            @Override
            public String toString() {
                return PoolLogger.describeCallable(callable);
            }
        };
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        shutdown = true;
        workerLock.lock();
        try {
            for (BlockingQueue<Runnable> queue : queues) {
                queue.offer(SHUTDOWN_SENTINEL);
            }
        } finally {
            workerLock.unlock();
        }
    }

    @Override
    public void shutdownNow() {
        shutdown = true;
        shutdownNow = true;

        workerLock.lock();
        try {
            for (Worker worker : workers) {
                Runnable pending;
                while ((pending = worker.queue().poll()) != null) {
                    if (pending != SHUTDOWN_SENTINEL) {
                        discardPendingTask(pending);
                    }
                }
                worker.queue().offer(SHUTDOWN_SENTINEL);
                Thread thread = worker.thread();
                if (thread != null) {
                    thread.interrupt();
                }
            }
        } finally {
            workerLock.unlock();
        }
    }

    public boolean isShutdown() {
        return shutdown;
    }

    public boolean isShutdownNow() {
        return shutdownNow;
    }

    public int getPoolSize() {
        workerLock.lock();
        try {
            return workers.size();
        } finally {
            workerLock.unlock();
        }
    }

    public int getIdleWorkerCount() {
        return idleWorkers.get();
    }

    public int getActiveWorkerCount() {
        return activeWorkers.get();
    }

    public String getPoolName() {
        return poolName;
    }

    void discardTask(Runnable task) {
        if (task != SHUTDOWN_SENTINEL) {
            rejectedHandler.rejectedExecution(task, this);
        }
    }

    void discardPendingTask(Runnable task) {
        if (task != SHUTDOWN_SENTINEL) {
            PoolLogger.logRejected(PoolLogger.describeTask(task) + " (discarded on shutdownNow)");
        }
    }

    boolean tryExitWorker(Worker worker) {
        workerLock.lock();
        try {
            if (workers.size() > corePoolSize) {
                removeWorker(worker);
                return true;
            }
            return false;
        } finally {
            workerLock.unlock();
        }
    }

    void workerStartedWaiting(Worker worker) {
        idleWorkers.incrementAndGet();
    }

    void workerStoppedWaiting(Worker worker) {
        idleWorkers.decrementAndGet();
    }

    void workerTerminated(Worker worker) {
        workerLock.lock();
        try {
            removeWorker(worker);
        } finally {
            workerLock.unlock();
        }
    }

    private void ensureMinSpareThreads() {
        if (isShutdown() || isShutdownNow()) {
            return;
        }
        workerLock.lock();
        try {
            while (workers.size() < maxPoolSize && idleWorkers.get() < minSpareThreads) {
                addWorker();
            }
        } finally {
            workerLock.unlock();
        }
    }

    private boolean offerTask(Runnable command) {
        workerLock.lock();
        try {
            if (queues.isEmpty()) {
                return false;
            }

            int start = Math.floorMod(roundRobinIndex.getAndIncrement(), queues.size());
            for (int offset = 0; offset < queues.size(); offset++) {
                int index = (start + offset) % queues.size();
                BlockingQueue<Runnable> queue = queues.get(index);
                if (queue.offer(command)) {
                    PoolLogger.logTaskAccepted(index, PoolLogger.describeTask(command));
                    return true;
                }
            }
            return false;
        } finally {
            workerLock.unlock();
        }
    }

    private boolean tryCreateWorkerAndOffer(Runnable command) {
        workerLock.lock();
        try {
            if (workers.size() >= maxPoolSize) {
                return false;
            }

            addWorker();
            int lastIndex = queues.size() - 1;
            BlockingQueue<Runnable> queue = queues.get(lastIndex);
            if (queue.offer(command)) {
                PoolLogger.logTaskAccepted(lastIndex, PoolLogger.describeTask(command));
                return true;
            }
            return false;
        } finally {
            workerLock.unlock();
        }
    }

    private void addWorker() {
        int queueId = queues.size();
        BlockingQueue<Runnable> queue = new ArrayBlockingQueue<>(queueSize);
        Worker worker = new Worker(this, queue, queueId, keepAliveNanos);
        Thread thread = threadFactory.newThread(worker);
        worker.bindThread(thread);

        queues.add(queue);
        workers.add(worker);
        activeWorkers.incrementAndGet();
        thread.start();
    }

    private void removeWorker(Worker worker) {
        workers.remove(worker);
        queues.remove(worker.queue());
        activeWorkers.decrementAndGet();
    }

    public static final class Builder {
        private final String poolName;
        private int corePoolSize = 2;
        private int maxPoolSize = 4;
        private long keepAliveTime = 5;
        private TimeUnit timeUnit = TimeUnit.SECONDS;
        private int queueSize = 5;
        private int minSpareThreads = 1;
        private RejectedExecutionHandler rejectedHandler = new AbortPolicy();
        private ThreadFactory threadFactory;

        private Builder(String poolName) {
            this.poolName = poolName;
            this.threadFactory = new NamedThreadFactory(poolName);
        }

        public Builder corePoolSize(int corePoolSize) {
            this.corePoolSize = corePoolSize;
            return this;
        }

        public Builder maxPoolSize(int maxPoolSize) {
            this.maxPoolSize = maxPoolSize;
            return this;
        }

        public Builder keepAliveTime(long keepAliveTime, TimeUnit timeUnit) {
            this.keepAliveTime = keepAliveTime;
            this.timeUnit = timeUnit;
            return this;
        }

        public Builder queueSize(int queueSize) {
            this.queueSize = queueSize;
            return this;
        }

        public Builder minSpareThreads(int minSpareThreads) {
            this.minSpareThreads = minSpareThreads;
            return this;
        }

        public Builder rejectedHandler(RejectedExecutionHandler rejectedHandler) {
            this.rejectedHandler = rejectedHandler;
            return this;
        }

        public Builder threadFactory(ThreadFactory threadFactory) {
            this.threadFactory = threadFactory;
            return this;
        }

        public CustomThreadPool build() {
            return new CustomThreadPool(
                    poolName,
                    corePoolSize,
                    maxPoolSize,
                    keepAliveTime,
                    timeUnit,
                    queueSize,
                    minSpareThreads,
                    rejectedHandler,
                    threadFactory
            );
        }
    }
}
