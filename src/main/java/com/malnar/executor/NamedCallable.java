package com.malnar.executor;

import java.util.concurrent.Callable;

/**
 * Callable with a human-readable name for logging and diagnostics.
 */
public interface NamedCallable<T> extends Callable<T> {

    String name();
}
