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
import io.reactivex.Observable;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Class to provide a TLMessagePipelineManager per application,
 * one application can only have one TLMessagePipelineManager
 */
public class MPFMessagePipelineManagerRegistry {
    private Map<String, TLMessagePipelineManager> tlMessagePipelineManagers = new ConcurrentHashMap<>();

    /**
     * To get the message pipeline manager.
     *
     * @param appName App Name
     * @return message pipeline manager
     */
    public TLMessagePipelineManager getTlMessagePipelineManager(String appName) {
        TLMessagePipelineManager manager = tlMessagePipelineManagers.get(appName);
        if (manager == null) {
            throw new IllegalStateException("No TLMessagePipelineManager found for app: " + appName);
        }
        return manager;
    }

    /**
     * Method to add a TLMessagePipelineManager to the registry, if one does not already exist
     *
     * @param moduleContext             moduleContext
     * @param contextLogger             logger
     * @param vertx                     vertx
     * @param messageHandlerRegistry    Registry of all the message handlers for the app
     */
    public synchronized void addPipelineManagerForApp(ModuleContext moduleContext, ContextLogger contextLogger,
                                                      Vertx vertx, TLMessageHandlerRegistry messageHandlerRegistry) {
        if (tlMessagePipelineManagers.get(moduleContext.getAppName()) == null) {
            tlMessagePipelineManagers.put(moduleContext.getAppName(), new TLMessagePipelineManager(moduleContext,
                    vertx, messageHandlerRegistry, moduleContext.getAppName()));
            contextLogger.info("tlMessagePipelineManagers is now size {}", tlMessagePipelineManagers.size());
        }
    }

    /**
     * Inform the pipeline manager registry that a manifest/appversion deployment has started
     *
     * @param appNames List of appNames for which deployment has started
     * @return Completable
     */
    public Completable deploymentStarted(Set<String> appNames) {
        return appNames.isEmpty()
                ? Completable.complete()
                : Observable.fromIterable(appNames)
                .flatMapCompletable(appName -> tlMessagePipelineManagers.get(appName).pausePipelinesForDeployment());
    }

    /**
     * Inform the pipeline manager registry that a manifest/appversion deployment has finished
     *
     * @param appNames List of appNames for which deployment has finished
     * @return Completable
     */
    public Completable deploymentFinished(Set<String> appNames) {
        return appNames.isEmpty()
                ? Completable.complete()
                : Observable.fromIterable(appNames)
                .flatMapCompletable(appName -> tlMessagePipelineManagers.get(appName).resumePipelinesAfterDeployment());
    }

    /**
     * Inform the pipeline manager registry that app startup has started
     *
     * @return Completable
     */
    public Completable startupStarted() {
        return tlMessagePipelineManagers.isEmpty()
                ? Completable.complete()
                : Observable.fromIterable(tlMessagePipelineManagers.values())
                .flatMapCompletable(TLMessagePipelineManager::pausePipelinesForStartup);
    }

    /**
     * Inform the pipeline manager registry that app startup has finished
     *
     * @return Completable
     */
    public Completable startupFinished() {
        return tlMessagePipelineManagers.isEmpty()
                ? Completable.complete()
                : Observable.fromIterable(tlMessagePipelineManagers.values())
                .flatMapCompletable(TLMessagePipelineManager::resumePipelinesAfterStartup);
    }
}
