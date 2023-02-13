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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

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
     * Notify pipeline manager for a given app that a manifest has been undeployed.
     *
     * @param appName       App which manifest is being undeployed for
     * @param manifestId    Manifest being undeployed
     */
    public void handleManifestUndeploy(String appName, String manifestId) {
        tlMessagePipelineManagers.get(appName).handleManifestUndeploy(manifestId);
    }

    /**
     * Update the module context for any pipeline managers with a stale module context.
     *
     * @param currentDeployment List of currently deployed modules
     */
    public void updateModuleContexts(List<ModuleContext> currentDeployment) {
        List<TLMessagePipelineManager> staleManagers = tlMessagePipelineManagers.values().stream()
                .filter(TLMessagePipelineManager::isModuleContextStale).collect(Collectors.toList());
        tlMessagePipelineManagers.forEach((appName, manager) -> {
            if (manager.isModuleContextStale()) {
                Optional<ModuleContext> newModuleContext = currentDeployment.stream()
                        .filter(mc -> appName.equals(mc.getAppName())).findFirst();
                if (newModuleContext.isPresent()) {
                    manager.updateModuleContextAndLogger(newModuleContext.get());
                } else {
                    manager.getContextLogger().warn("Unable to find a deployed ModuleContext for app {}. "
                            + "The TLMessagePipelineManager's ModuleContext will remain stale until a new manifest "
                            + "is deployed.", appName);
                }
            }
        });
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
     * @param appNames List of appNames for which deployment has finished
     * @return Completable
     */
    public Completable deploymentFinished(Set<String> appNames) {
        return Observable.fromIterable(appNames).flatMapCompletable(this::resumePipelinesAfterDeployment);
    }

    /**
     * Signal the pipeline manager to resume pipelines after deployment if the manager exists
     *
     * @param appName App name to resume manager for
     * @return Completable
     */
    private Completable resumePipelinesAfterDeployment(String appName) {
        return Optional.ofNullable(tlMessagePipelineManagers.get(appName))
                .map(manager -> manager.resumePipelinesAfterDeployment(appStartupComplete.get()))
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
