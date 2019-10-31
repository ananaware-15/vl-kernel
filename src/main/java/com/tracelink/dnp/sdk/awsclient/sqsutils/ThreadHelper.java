package com.tracelink.dnp.sdk.awsclient.sqsutils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public class ThreadHelper {
    private static Logger logger = LoggerFactory.getLogger(SqsRequestQueuePollingTask.class);
    private static ExecutorService executorService = null;
    private int threadCount;

    /**
     * Set the executor service to use.
     * @param executorService - executor service
     */
    public static void setExecutorService(ExecutorService executorService) {
        ThreadHelper.executorService = executorService;
    }

    /**
     * Initialize the executor service.
     * Synchronized to be thread-safe.
     *
     * @return the ExecutorService handle
     */
    public static synchronized ExecutorService getExecutorService() {
        if (executorService == null) {
            throw new IllegalStateException("ThreadHelper must be configured with a thread pool prior to use");
        }
        return executorService;
    }

    /**
     * Shutdown the running context so it can be recycled.
     */
    public static synchronized void terminate() {
        getExecutorService().shutdownNow();
    }

    /**
     * Wait for ExecutorService to Terminate.
     */
    public static synchronized void waitForTerminate() {
        getExecutorService().shutdownNow();
        try {
            getExecutorService().awaitTermination(1, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            logger.error("Error shutting down thread pool", e);
        }
        executorService = null;
    }

    public static CompletableFuture<Void> submit(Runnable task) {
        return CompletableFuture.runAsync(task, getExecutorService());
    }

    public static <V> CompletableFuture<V> submit(Supplier<V> task) {
        return CompletableFuture.supplyAsync(task, getExecutorService());
    }
}
