/*
 * Copyright (c) 2019 TraceLink, Inc All Rights Reserved
 * User: nyang
 * Date: 2019-04-16
 */

package com.tracelink.tde.sdk.database.worldview.util;

import com.tracelink.tde.api.database.result.Result;
import io.reactivex.Single;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.util.concurrent.CountDownLatch;

public class WaitWorldviewResultThread extends Thread {

    protected static final Logger logger = LoggerFactory.getLogger(WaitWorldviewResultThread.class);

    Single<? extends Result> worldviewResult;
    SingleResult asyncResult;
    CountDownLatch latch;

    /**
     * Thread for waiting Async WorldviewResult
     * @param worldviewResult Single of WorldviewResult
     * @param asyncResult result of async call
     * @param latch CountDownLatch
     */
    public WaitWorldviewResultThread(Single<? extends Result> worldviewResult,
                                     SingleResult asyncResult, CountDownLatch latch) {
        this.worldviewResult = worldviewResult;
        this.asyncResult = asyncResult;
        this.latch = latch;
    }

    @Override
    public void run() {
        worldviewResult
                .doOnSubscribe( start -> {
                    logger.info("Worldview Async Result start.");
                })
                .doOnSuccess(res -> {
                    asyncResult.succeeded = true;
                    asyncResult.worldviewResult = res;
                }).doOnError(err -> {
                    asyncResult.succeeded = false;
                    asyncResult.err = err.getMessage();
                    logger.error("Worldview Async Result has error: " + err.getMessage());
                    throw new Exception(err.getCause().getMessage());
                }).subscribe();

        asyncResult.operationStatus = SingleResult.OperationStatus.COMPLETED;
        latch.countDown();
    }
}
