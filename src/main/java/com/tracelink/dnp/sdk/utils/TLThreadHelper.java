package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Scheduler;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Thread Helper class to be used to get executor service and scheduler for handling blocking operations
 */
public class TLThreadHelper {
    private static Scheduler threadPoolScheduler = null;
    private static ExecutorService threadPoolExecutorService = null;

    /**
     * Get Vertx's thread pool loop scheduler
     * Use the scheduler with Rx's subscribeOn operator
     *
     * @return Scheduler
     */
    public static synchronized Scheduler getThreadPoolScheduler() {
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

    /**
     * @param poolSize             the thread pool size
     * @param queueSize            the thread pool queue size
     * @param threadPoolPrefixName the prefix name of the thread pool
     * @return a new ExecutorService.
     */
    public static ExecutorService newThreadPoolExecutor(int poolSize, int queueSize, String threadPoolPrefixName) {
        return new ThreadPoolExecutor(poolSize,
                poolSize,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingDeque<>(queueSize),
                createThreadFactory(threadPoolPrefixName),
                new WaitForCapacityPolicy(threadPoolPrefixName));
    }

    private static ThreadFactory createThreadFactory(String threadPoolPrefixName) {
        if (StringUtils.isEmpty(threadPoolPrefixName)) {
            return Executors.defaultThreadFactory();
        }
        return Try.of(() -> {
                    String threadFactoryNamePrefixFieldName = "namePrefix";
                    ThreadFactory threadFactory = Executors.defaultThreadFactory();
                    String originalFieldValue = FieldUtils.readField(threadFactory,
                            threadFactoryNamePrefixFieldName,
                            true)
                            .toString();
                    String newFieldValue = originalFieldValue.replace("pool", threadPoolPrefixName);
                    FieldUtils.writeDeclaredField(threadFactory, threadFactoryNamePrefixFieldName, newFieldValue, true);
                    return threadFactory;
                }
        ).orElse(Executors.defaultThreadFactory());
    }

    private static class WaitForCapacityPolicy implements RejectedExecutionHandler {

        private static final long TIMEOUT_MS = 5000;
        private final String prefixName;

        WaitForCapacityPolicy(String prefixName) {
            this.prefixName = prefixName;
        }

        @Override
        public void rejectedExecution(Runnable runnable, ThreadPoolExecutor threadPoolExecutor) {
            try {
                if (!threadPoolExecutor.getQueue().offer(runnable, TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    throw new InterruptedException("Timeout waiting for thread pool queue [" + prefixName + "]");
                }
            } catch (InterruptedException e) {
                throw new RejectedExecutionException("Task " + runnable.toString() + " rejected", e);
            }
        }
    }
}
