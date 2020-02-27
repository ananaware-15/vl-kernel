package com.tracelink.dnp.sdk.utils;

import io.reactivex.Scheduler;
import io.reactivex.schedulers.Schedulers;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Thread Helper class to be used to get executor service and scheduler for handling blocking operations
 */
public class TLThreadHelper {
    private static Scheduler vertxEventLoopScheduler = null;
    private static Scheduler threadPoolScheduler = null;
    private static ExecutorService threadPoolExecutorService = null;

    /**
     * Set Vertx's event loop scheduler, to bring back the exection to event loop
     *
     * @param scheduler Event Loop scheduler
     */
    public static void setVertxEventLoopScheduler(Scheduler scheduler) {
        if (scheduler == null) {
            throw new IllegalStateException("Scheduler cannot be null");
        }
        vertxEventLoopScheduler = scheduler;
    }

    /**
     * Get Vertx's event loop scheduler
     * Use the scheduler with Rx's observeOn operator
     * Always use this after the completion of the blocking operation to bring back the execution to event loop
     *
     * @return Scheduler
     */
    public static synchronized Scheduler getVertxEventLoopScheduler() {
        if (vertxEventLoopScheduler == null) {
            throw new IllegalStateException(
                    "TLThreadHelper must be configured with a vertx event loop scheduler " + "prior to use");
        }
        return vertxEventLoopScheduler;
    }

    /**
     * Get Vertx's thread pool loop scheduler
     * Use the scheduler with Rx's subscribeOn operator
     *
     * @return Scheduler
     */
    public static synchronized Scheduler getVertxThreadPoolScheduler() {
        if (threadPoolScheduler == null) {
            throw new IllegalStateException(
                        "TLThreadHelper must be configured with a thread pool scheduler " + "prior to use");
        }
        return threadPoolScheduler;
    }

    /**
     * Set Executor Service to execute blocking operations
     *
     * @param executorService ExecutorService
     */
    public static void setThreadPoolExecutorService(ExecutorService executorService) {
        if (executorService == null) {
            throw new IllegalStateException("ExecutorService cannot be null");
        }
        threadPoolExecutorService = executorService;
        threadPoolScheduler = Schedulers.from(executorService);
    }

    /**
     * Get executor service to execute blocking operations
     *
     * @return ExecutorService
     */
    public static synchronized ExecutorService getThreadPoolExecutorService() {
        if (threadPoolExecutorService == null) {
            throw new IllegalStateException("TLThreadHelper must be configured with a thread pool prior to use");
        }
        return threadPoolExecutorService;
    }

    /**
     * Shutdown the running context so it can be recycled.
     */
    public static synchronized void terminate() {
        threadPoolExecutorService.shutdownNow();
    }

    /**
     * Wait for ExecutorService to Terminate.
     */
    public static synchronized void waitForTerminate() {
        threadPoolExecutorService.shutdown();
        try {
            threadPoolExecutorService.awaitTermination(1, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            return;
        }
        threadPoolExecutorService = null;
    }

    public static CompletableFuture<Void> submit(Runnable task) {
        return CompletableFuture.runAsync(task, threadPoolExecutorService);
    }

    public static <V> CompletableFuture<V> submit(Supplier<V> task) {
        return CompletableFuture.supplyAsync(task, threadPoolExecutorService);
    }
}
