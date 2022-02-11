package com.tracelink.dnp.sdk.mpf.utils;

import io.reactivex.Scheduler;
import io.reactivex.schedulers.Schedulers;
import org.jetbrains.annotations.NotNull;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public class MPFExecutorUtils {

    private static ExecutorService executorService;
    private static Scheduler scheduler;
    private static MPFExecutorUtils INSTANCE = null;

    private MPFExecutorUtils() {
    }

    /**
     * Initialize the Executor by creating a custom threadpool
     *
     * @param noOfConsumers the number of consumers
     * @return an instance of the class
     */
    public static synchronized MPFExecutorUtils init(int noOfConsumers) {
        if (INSTANCE == null) {
            INSTANCE = new MPFExecutorUtils();
            executorService = Executors.newFixedThreadPool(noOfConsumers,
                    new ThreadFactory() {
                        private final SecurityManager manager = System.getSecurityManager();
                        private final AtomicInteger poolNumber = new AtomicInteger(1);
                        private final ThreadGroup group = (manager != null) ? manager.getThreadGroup() :
                                Thread.currentThread().getThreadGroup();
                        private final AtomicInteger threadNumber = new AtomicInteger(1);
                        private final String namePrefix = "mpf-consumer-" + poolNumber.getAndIncrement() + "-thread-";

                        @Override
                        public Thread newThread(@NotNull Runnable runnable) {
                            Thread thread = new Thread(group, runnable,
                                    namePrefix + threadNumber.getAndIncrement(),
                                    0);
                            if (thread.isDaemon()) {
                                thread.setDaemon(false);
                            }
                            if (thread.getPriority() != Thread.NORM_PRIORITY) {
                                thread.setPriority(Thread.NORM_PRIORITY);
                            }
                            return thread;
                        }
                    });
            scheduler = Schedulers.from(executorService);
        }
        return INSTANCE;
    }

    /**
     * Gets a Scheduler that holds custom threadpool
     *
     * @return a Scheduler
     */
    public static Scheduler getConsumerThreadPool() {
        if (INSTANCE == null) {
            throw new RuntimeException("ExecutorUtils is not initialized");
        } else {
            return scheduler;
        }
    }
}