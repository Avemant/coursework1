package com.malnar.executor;

/**
 * Runs the rejected task in the calling thread.
 * Provides back-pressure under overload but may block submitters and reduce throughput.
 */
public class CallerRunsPolicy implements RejectedExecutionHandler {

    @Override
    public void rejectedExecution(Runnable task, CustomThreadPool executor) {
        String description = PoolLogger.describeTask(task);
        PoolLogger.logRejected(description + " (fallback: caller thread)");
        if (!executor.isShutdown()) {
            task.run();
        }
    }
}
