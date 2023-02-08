package com.tracelink.dnp.sdk.circuitbreaker;

import io.vavr.Lazy;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

public class CircuitBreakerSchedulerFactory {

    private static Lazy<CircuitBreakerSchedulerFactory> lazyInstance = Lazy.of(CircuitBreakerSchedulerFactory::new);
    private Lazy<ScheduledExecutorService> lazyScheduler = Lazy
            .of(() -> Executors.newSingleThreadScheduledExecutor(threadTask -> {
                Thread thread = new Thread(threadTask, "CircuitBreakerAutoTransitionThread");
                thread.setDaemon(true);
                return thread;
            }));

    private CircuitBreakerSchedulerFactory() {
    }

    public static CircuitBreakerSchedulerFactory getInstance() {
        return lazyInstance.get();
    }

    public ScheduledExecutorService getScheduler() {
        return lazyScheduler.get();
    }
}
