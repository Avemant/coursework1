package com.malnar.executor;

import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;

final class PoolLogger {

    private PoolLogger() {
    }

    static void logThreadCreated(String threadName) {
        System.out.println("[ThreadFactory] Creating new thread: " + threadName);
    }

    static void logThreadTerminated(String threadName) {
        System.out.println("[Worker] " + threadName + " terminated.");
    }

    static void logTaskAccepted(int queueId, String description) {
        System.out.println("[Pool] Task accepted into queue #" + queueId + ": " + description);
    }

    static void logRejected(String description) {
        System.out.println("[Rejected] Task " + description + " was rejected due to overload!");
    }

    static void logTaskExecution(String threadName, String description) {
        System.out.println("[Worker] " + threadName + " executes " + description);
    }

    static void logIdleTimeout(String threadName) {
        System.out.println("[Worker] " + threadName + " idle timeout, stopping.");
    }

    static String describeTask(Runnable task) {
        if (task instanceof FutureTask<?> futureTask) {
            return futureTask.toString();
        }
        if (task instanceof NamedTask namedTask) {
            return namedTask.name();
        }
        return task.getClass().getSimpleName() + "@" + Integer.toHexString(System.identityHashCode(task));
    }

    static String describeCallable(Callable<?> callable) {
        if (callable instanceof NamedCallable<?> namedCallable) {
            return namedCallable.name();
        }
        return callable.getClass().getSimpleName() + "@" + Integer.toHexString(System.identityHashCode(callable));
    }
}
