package com.malnar.executor;

/**
 * Runnable with a human-readable name for logging and diagnostics.
 */
public interface NamedTask extends Runnable {

    String name();
}
