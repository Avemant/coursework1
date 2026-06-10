package com.malnar.executor;

/**
 * Rejects the task and throws {@link TaskRejectedException}.
 * Suitable for overload protection: the caller receives immediate feedback
 * and can retry or degrade gracefully. Downside: callers must handle failures explicitly.
 */
public class AbortPolicy implements RejectedExecutionHandler {

    @Override
    public void rejectedExecution(Runnable task, CustomThreadPool executor) {
        String description = PoolLogger.describeTask(task);
        PoolLogger.logRejected(description);
        throw new TaskRejectedException("Task rejected due to overload: " + description);
    }
}
