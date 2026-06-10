package com.malnar.executor;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Creates uniquely named worker threads and logs their lifecycle events.
 */
public class NamedThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger threadCounter = new AtomicInteger(0);

    public NamedThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable runnable) {
        String threadName = poolName + "-worker-" + threadCounter.incrementAndGet();
        PoolLogger.logThreadCreated(threadName);
        Thread thread = new Thread(runnable, threadName);
        thread.setDaemon(false);
        return thread;
    }
}
