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

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_PIPELINE_REGISTRY_KEY;

/**
 * The Singleton class to provide a TLMessagePipelineManager,
 * one application can only have one TLMessagePipelineManager
 */
public class MPFMessagePipelineManagerRegistry {
    private TLMessagePipelineManager tlMessagePipelineManager;
    private volatile boolean initialized = false;

    /**
     * Get registry instance.
     *
     * @param vertx Vertx object registry is stored
     * @return Global registry instance
     */
    public static synchronized MPFMessagePipelineManagerRegistry getInstance(Vertx vertx) {
        MPFMessagePipelineManagerRegistry registry = vertx.getOrCreateContext().get(MPF_PIPELINE_REGISTRY_KEY);
        if (registry == null) {
            registry = new MPFMessagePipelineManagerRegistry();
            vertx.getOrCreateContext().put(MPF_PIPELINE_REGISTRY_KEY, registry);
        }

        return registry;
    }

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
     * @param moduleContext - moduleContext
     * @param contextLogger - logger
     * @param vertx         - vertx
     */
    public synchronized void init(ModuleContext moduleContext, ContextLogger contextLogger, Vertx vertx) {
        if (!initialized) {
            tlMessagePipelineManager = new TLMessagePipelineManager(moduleContext, contextLogger, vertx);
            initialized = true;
        }
    }
}
