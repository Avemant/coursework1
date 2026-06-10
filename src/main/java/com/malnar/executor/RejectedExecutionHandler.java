package com.malnar.executor;

/**
 * Policy invoked when the pool cannot accept a new task.
 */
@FunctionalInterface
public interface RejectedExecutionHandler {

    void rejectedExecution(Runnable task, CustomThreadPool executor);
}
