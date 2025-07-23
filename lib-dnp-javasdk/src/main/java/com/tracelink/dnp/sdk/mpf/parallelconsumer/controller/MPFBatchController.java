/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.controller;

import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.Map;

/**
 * Controller uses for batch processing with PC.
 *<p>
 * Created by Alex Stucki on 118UN2025
 */
public class MPFBatchController extends MPFController {

    /**
     * Constructor for MPFBatchController. Simply initializes super class.
     *
     * @param pipeline Pipeline for the app
     * @param config   kafka configuration
     */
    public MPFBatchController(TLMessagePipeline pipeline, MPFKafkaConfig config) {
        super(pipeline, config);
    }

    @Override
    protected Single<Map<TLMessageProcessor, MPFPayloadBase>> getMessageProcessors(MPFPayloadBase message,
                                                                                MessageHolder messageHolder) {
        return super.getMessageProcessors(message, messageHolder)
                .doOnSuccess(processorMap -> messageHolder.setHandlers(processorMap.keySet()));
    }

    @Override
    protected Completable setMessageStateInRedis(MessageHolder messageHolder) {
        // Wait to set message state until preCommitHook is called.
        return Completable.complete();
    }

    @Override
    public void trimMessageHolder(MessageHolder messageHolder) {
        // No-op. Adapter needed to set message state after pre commit hook executes
    }

    @Override
    public Single<Boolean> shouldMessageBeSkipped(MessageAdapter adapter) {
        return adapter.shouldMessageBeSkipped(true);
    }
}
