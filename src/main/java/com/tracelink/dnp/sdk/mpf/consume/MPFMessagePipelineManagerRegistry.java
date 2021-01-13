/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.MpfConsumerGoodies;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.reactivex.core.Vertx;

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
     * @return Global registry instance
     */
    public static MPFMessagePipelineManagerRegistry getInstance() {
        return MPFMessagePipelineManagerRegistryInner.INSTANCE;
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
     * @param goodies       - good stuff
     */
    public synchronized void init(ModuleContext moduleContext, ContextLogger contextLogger, Vertx vertx,
                                  MpfConsumerGoodies goodies) {
        if (!initialized) {
            tlMessagePipelineManager = new TLMessagePipelineManager(moduleContext, contextLogger, vertx, goodies);
            initialized = true;
        }
    }

    private static class MPFMessagePipelineManagerRegistryInner {
        private static final MPFMessagePipelineManagerRegistry INSTANCE = new MPFMessagePipelineManagerRegistry();
    }
}
