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
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Class to provide a TLMessagePipelineManager per application,
 * one application can only have one TLMessagePipelineManager
 */
public class MPFMessagePipelineManagerRegistry {
    private Map<String, TLMessagePipelineManager> tlMessagePipelineManagers = new ConcurrentHashMap<>();
    private AtomicBoolean appStartupComplete = new AtomicBoolean(false);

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
        tlMessagePipelineManagers.computeIfAbsent(moduleContext.getAppName(), name -> {
            contextLogger.info("Creating TLMessagePipelineManager for app [{}]", moduleContext.getAppName());
            return new TLMessagePipelineManager(moduleContext, vertx, messageHandlerRegistry);
        });
        contextLogger.info("MPFMessagePipelineManagerRegistry's tlMessagePipelineManagers map is now size {}",
                tlMessagePipelineManagers.size());
    }

    /**
     * Inform the pipeline manager registry that a manifest deployment has started
     *
     * @param appNames List of appNames for which deployment has started
     * @return Completable
     */
    public Completable deploymentStarted(Set<String> appNames) {
        return Observable.fromIterable(appNames).flatMapCompletable(this::pausePipelinesForDeployment);
    }

    /**
     * Signal the pipeline manager to pause their pipelines for deployment if the manager exists.
     *
     * @param appName App name to pause manager for
     * @return Completable
     */
    private Completable pausePipelinesForDeployment(String appName) {
        return Optional.ofNullable(tlMessagePipelineManagers.get(appName))
                .map(TLMessagePipelineManager::pausePipelinesForDeployment)
                .orElse(Completable.complete());
    }

    /**
     * Inform the pipeline manager registry that a manifest deployment has finished
     *
     * @param moduleContexts List of ModuleContexts for which deployment has finished
     * @return Completable
     */
    public Completable deploymentFinished(List<ModuleContext> moduleContexts) {
        return Observable.fromIterable(moduleContexts).flatMapCompletable(this::resumePipelinesAfterDeployment);
    }

    /**
     * Signal the pipeline manager to resume pipelines after deployment if the manager exists
     *
     * @param moduleContext ModuleContext to update pipeline with
     * @return Completable
     */
    private Completable resumePipelinesAfterDeployment(ModuleContext moduleContext) {
        return Optional.ofNullable(tlMessagePipelineManagers.get(moduleContext.getAppName()))
                .map(manager -> manager.resumePipelinesAfterDeployment(appStartupComplete.get(), moduleContext))
                .orElse(Completable.complete());
    }

    /**
     * Inform the pipeline manager registry that app startup has started
     *
     * @return Completable
     */
    public Completable startupStarted() {
        return Completable.defer(() -> {
            appStartupComplete.set(false);
            return Observable.fromIterable(tlMessagePipelineManagers.values())
                    .flatMapCompletable(TLMessagePipelineManager::pausePipelinesForStartup);
        });
    }

    /**
     * Inform the pipeline manager registry that app startup has finished
     *
     * @return Completable
     */
    public Completable startupFinished() {
        return Completable.defer(() -> {
            appStartupComplete.set(true);
            return Observable.fromIterable(tlMessagePipelineManagers.values())
                    .flatMapCompletable(TLMessagePipelineManager::resumePipelinesAfterStartup);
        });
    }
}
