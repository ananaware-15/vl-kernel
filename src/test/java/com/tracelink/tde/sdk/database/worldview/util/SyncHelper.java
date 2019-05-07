/*
 * Copyright (c) 2019 TraceLink, Inc All Rights Reserved
 * User: nyang
 * Date: 2019-04-16
 */

package com.tracelink.tde.sdk.database.worldview.util;

import com.tracelink.tde.api.database.result.Result;
import io.reactivex.Single;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class SyncHelper {

    private static ExecutorService executor;
    private static ThreadPoolExecutor pool;

    static SyncHelper instance;

    /**
     * Singleton Pattern for SyncHelper
     * @return SyncHelper
     */
    public static SyncHelper getSynHelperInstance() {
        if (instance == null) {
            instance = new SyncHelper();
        }
        return instance;
    }

    private SyncHelper() {
        this.executor = Executors.newCachedThreadPool();
        this.pool = (ThreadPoolExecutor) executor;
    }

    /**
     * Blocking method for waiting Worldview Result
     * @param resultSingle Single of WorldviewResult
     * @param ttl ttl for time out
     * @param <T> subclass of WorldviewResult
     * @return SingleResult
     */
    public <T extends Result> SingleResult blockForResult(Single<T> resultSingle, long ttl) {
        final CountDownLatch latch = new CountDownLatch(1);
        SingleResult asyncResult = new SingleResult();

        executor.submit(new WaitWorldviewResultThread(resultSingle, asyncResult, latch));

        while (asyncResult.operationStatus == SingleResult.OperationStatus.NOT_DONE) {
            try {
                if (!latch.await(ttl, TimeUnit.MILLISECONDS)) {
                    asyncResult.operationStatus = SingleResult.OperationStatus.TIME_OUT;
                }
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
        return asyncResult;

    }
}
