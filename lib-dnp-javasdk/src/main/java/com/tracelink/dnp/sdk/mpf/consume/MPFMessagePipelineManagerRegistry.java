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
        if (tlMessagePipelineManagers.get(moduleContext.getAppName()) == null) {
            tlMessagePipelineManagers.put(moduleContext.getAppName(), new TLMessagePipelineManager(moduleContext,
                    vertx, messageHandlerRegistry));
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
        return Single.fromCallable(appNames::isEmpty)
                .flatMapCompletable(appNamesIsEmpty -> appNamesIsEmpty
                        ? Completable.complete()
                        : Observable.fromIterable(appNames).flatMapCompletable(this::pausePipelinesForDeployment));
    }

    /**
     * Signal the pipeline manager to pause their pipelines for deployment if the manager exists.
     *
     * @param appName App name to pause manager for
     * @return Completable
     */
    private Completable pausePipelinesForDeployment(String appName) {
        return Single.fromCallable(() -> Optional.ofNullable(tlMessagePipelineManagers.get(appName)))
                .flatMapCompletable(manager -> manager.isEmpty()
                        ? Completable.complete() : manager.get().pausePipelinesForDeployment());
    }

    /**
     * Inform the pipeline manager registry that a manifest/appversion deployment has finished
     *
     * @param appNames List of appNames for which deployment has finished
     * @return Completable
     */
    public Completable deploymentFinished(Set<String> appNames) {
        return Single.fromCallable(appNames::isEmpty)
                .flatMapCompletable(appNamesIsEmpty -> appNamesIsEmpty
                        ? Completable.complete()
                        : Observable.fromIterable(appNames).flatMapCompletable(this::resumePipelinesAfterDeployment));
    }

    /**
     * Signal the pipeline manager to resume pipelines after deployment if the manager exists
     *
     * @param appName App name to resume manager for
     * @return Completable
     */
    private Completable resumePipelinesAfterDeployment(String appName) {
        return Single.fromCallable(() -> Optional.ofNullable(tlMessagePipelineManagers.get(appName)))
                .flatMapCompletable(manager -> manager.isEmpty()
                        ? Completable.complete() : manager.get()
                        .resumePipelinesAfterDeployment(appStartupComplete.get()));
    }

    /**
     * Inform the pipeline manager registry that app startup has started
     *
     * @return Completable
     */
    public Completable startupStarted() {
        return Single.fromCallable(() -> {
            appStartupComplete.set(false);
            return tlMessagePipelineManagers.isEmpty();
        }).flatMapCompletable(isEmpty -> isEmpty
                ? Completable.complete()
                : Observable.fromIterable(tlMessagePipelineManagers.values())
                .flatMapCompletable(TLMessagePipelineManager::pausePipelinesForStartup));
    }

    /**
     * Inform the pipeline manager registry that app startup has finished
     *
     * @return Completable
     */
    public Completable startupFinished() {
        return Single.fromCallable(() -> {
            appStartupComplete.set(true);
            return tlMessagePipelineManagers.isEmpty();
        }).flatMapCompletable(isEmpty -> isEmpty
                ? Completable.complete()
                : Observable.fromIterable(tlMessagePipelineManagers.values())
                .flatMapCompletable(TLMessagePipelineManager::resumePipelinesAfterStartup));
    }
}
