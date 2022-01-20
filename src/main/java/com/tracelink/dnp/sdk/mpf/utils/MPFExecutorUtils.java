package com.tracelink.dnp.sdk.mpf.utils;

import io.reactivex.Scheduler;
import io.reactivex.schedulers.Schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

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
            executorService = Executors.newFixedThreadPool(noOfConsumers);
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