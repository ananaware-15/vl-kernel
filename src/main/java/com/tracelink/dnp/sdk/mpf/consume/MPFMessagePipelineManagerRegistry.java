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
import io.vertx.reactivex.core.Vertx;

/**
 * The Singleton class to provide a TLMessagePipelineManager,
 * one application can only have one TLMessagePipelineManager
 */
public class MPFMessagePipelineManagerRegistry {
    private static TLMessagePipelineManager tlMessagePipelineManager;
    private static volatile boolean initialized = false;

    /**
     * To get the message pipeline manager
     * @return  message pipeline manager
     */
    public static TLMessagePipelineManager getTlMessagePipelineManager() {
        if (!initialized) {
            throw new IllegalStateException("MPFConfigRetrieverRegistry not initialized");
        }
        return tlMessagePipelineManager;
    }

    public static MPFMessagePipelineManagerRegistry getInstance() {
        return MPFMessagePipelineManagerRegistryInner.INSTANCE;
    }

    /**
     * Method to initialize MPFMessagePipelineManagerRegistry
     * @param moduleContext     - moduleContext
     * @param contextLogger     - logger
     * @param vertx             - vertx
     */
    public synchronized void init(ModuleContext moduleContext, ContextLogger contextLogger, Vertx vertx) {
        if (!initialized) {
            tlMessagePipelineManager = new TLMessagePipelineManager(moduleContext, contextLogger, vertx);
            initialized = true;
        }
    }

    private static class MPFMessagePipelineManagerRegistryInner {
        private static MPFMessagePipelineManagerRegistry INSTANCE = new MPFMessagePipelineManagerRegistry();
    }
}
