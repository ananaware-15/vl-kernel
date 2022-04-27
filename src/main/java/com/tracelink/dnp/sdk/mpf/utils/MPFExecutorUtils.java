/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.reactivex.Scheduler;
import io.reactivex.schedulers.Schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Class to offload MPF consumer task from vert.x unbounded thread pool to custom bounded thread pool
 * The size of the thread pool is twice the number of core on the machine.
 */
public class MPFExecutorUtils {

    private static volatile Scheduler scheduler;

    private MPFExecutorUtils() {
    }

    /**
     * Initialize the Executor by creating a custom thread pool
     *
     */
    private static synchronized void init() {
        if (scheduler == null) {
            int cores = Runtime.getRuntime().availableProcessors();
            ExecutorService service = Executors.newFixedThreadPool(cores * 2,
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