package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.reactivex.Scheduler;
import io.reactivex.schedulers.Schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class MPFExecutorUtils {

    private static Scheduler scheduler;

    private MPFExecutorUtils() {
    }

    /**
     * Initialize the Executor by creating a custom thread pool
     *
     */
    private static synchronized void init() {
        if (scheduler == null) {
            // TODO: Fixed thread pool size of 50. Use config value
            ExecutorService service = Executors.newFixedThreadPool(50,
                    new ThreadFactoryBuilder().setNameFormat("mpf-consumer-%d").build());
            scheduler = Schedulers.from(service);
        }
    }

    /**
     * Gets a Scheduler that holds custom thread pool
     *
     * @return a Scheduler
     */
    public static Scheduler getConsumerThreadPool() {
        if (scheduler == null) {
            synchronized (MPFExecutorUtils.class) {
                if (scheduler == null) {
                    init();
                }
            }
        }
        return scheduler;
    }
}