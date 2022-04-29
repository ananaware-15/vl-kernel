/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;

import io.reactivex.Completable;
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
     * @param messageHandlerRegistry Registry of all the message handlers for the app
     */
    public synchronized void init(ModuleContext moduleContext, ContextLogger contextLogger, Vertx vertx,
                                  TLMessageHandlerRegistry messageHandlerRegistry) {
        if (!initialized) {
            contextLogger.info("Initializing TLMessagePipelineManager");
            tlMessagePipelineManager = new TLMessagePipelineManager(moduleContext, vertx, messageHandlerRegistry);
            initialized = true;
            contextLogger.info("Successfully Initialized TLMessagePipelineManager");
        }
    }

    /**
     * Inform the pipeline manager registry that a manifest/appversion deployment has started
     *
     * @return Completable
     */
    public Completable deploymentStarted() {
        return initialized
                ? tlMessagePipelineManager.pausePipelinesForDeployment()
                : Completable.complete();
    }

    /**
     * Inform the pipeline manager registry that a manifest/appversion deployment has finished
     *
     * @return Completable
     */
    public Completable deploymentFinished() {
        return initialized
                ? tlMessagePipelineManager.resumePipelinesAfterDeployment()
                : Completable.complete();
    }

    /**
     * Inform the pipeline manager registry that app startup has started
     *
     * @return Completable
     */
    public Completable startupStarted() {
        return initialized
                ? tlMessagePipelineManager.pausePipelinesForStartup()
                : Completable.complete();
    }

    /**
     * Inform the pipeline manager registry that app startup has finished
     *
     * @return Completable
     */
    public Completable startupFinished() {
        return initialized
                ? tlMessagePipelineManager.resumePipelinesAfterStartup()
                : Completable.complete();
    }
}
