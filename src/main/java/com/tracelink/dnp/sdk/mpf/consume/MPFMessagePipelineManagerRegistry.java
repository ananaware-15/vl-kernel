/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;

import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import io.vertx.reactivex.core.Vertx;

/**
 * The Singleton class to provide a TLMessagePipelineManager,
 * one application can only have one TLMessagePipelineManager
 */
public class MPFMessagePipelineManagerRegistry {
    private TLMessagePipelineManager tlMessagePipelineManager;
    private volatile boolean initialized = false;

    /**
     * To get the message pipeline manager.
     *
     * @return message pipeline manager
     */
    public TLMessagePipelineManager getTlMessagePipelineManager() {
        if (!initialized) {
            throw new IllegalStateException("MPFConfigRetrieverRegistry not initialized");
        }
        return tlMessagePipelineManager;
    }

    /**
     * Method to initialize MPFMessagePipelineManagerRegistry.
     *
     * @param moduleContext          moduleContext
     * @param contextLogger          logger
     * @param vertx                  vertx
     * @param prefixLookupManager    prefixLookupManager
     * @param messageHandlerRegistry Registry of all the message handlers for the app
     */
    public synchronized void init(ModuleContext moduleContext, ContextLogger contextLogger, Vertx vertx,
                                  PrefixLookupManagerVertex prefixLookupManager,
                                  TLMessageHandlerRegistry messageHandlerRegistry) {
        if (!initialized) {
            tlMessagePipelineManager = new TLMessagePipelineManager(moduleContext, contextLogger, vertx,
                    prefixLookupManager, messageHandlerRegistry);
            initialized = true;
        }
    }
}
