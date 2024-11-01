/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.MpfConfigurationSettingTypeDefinition;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_902_DISABLE_MPFMESSAGE_THROTTLING;

/**
 * Class to provide a TLMessagePipelineManager per application,
 * one application can only have one TLMessagePipelineManager
 */
public class MPFMessagePipelineManagerRegistry {
    private Map<String, TLMessagePipelineManager> tlMessagePipelineManagers = new ConcurrentHashMap<>();
    private AtomicBoolean appStartupComplete = new AtomicBoolean(false);
    private Map<String, Long> messageToMemoryConsumed = new ConcurrentHashMap<>();
    private Set<String> failedDeployments = new ConcurrentHashSet<>();
    private static final MPFMessagePipelineManagerRegistry INSTANCE = new MPFMessagePipelineManagerRegistry();
    private MpfConfigurationSettingTypeDefinition mpfConfig;
    private boolean messageConsumptionEnabled = true;
    static final int DEFAULT_MAX_MESSAGE_MEMORY_PERCENTAGE = 20;
    static final boolean DEFAULT_THROTTLING_DISABLED = false;

    private MPFMessagePipelineManagerRegistry() {
        KernelConfigMonitor.register(this::handleKernelConfigChange);
    }

    /**
     * Handle config changes. Disable message consumption if it is enabled and config switches to false. Enable message
     * consumption if it is disabled and config switches to true.
     *
     * @param kernelConfig New config
     * @return Completable
     */
    private Completable handleKernelConfigChange(KernelConfigurationSettingsTypeDefinition kernelConfig) {
        return Completable.fromAction(() -> this.mpfConfig = kernelConfig.getMpfConfigurationSetting())
                .andThen(Completable.defer(() -> {
                    boolean enableMessageConsumption = Optional.ofNullable(mpfConfig)
                            .map(MpfConfigurationSettingTypeDefinition::getEnableMessageConsumption)
                            .orElseGet(() -> true);
                    if (messageConsumptionEnabled && !enableMessageConsumption) {
                        messageConsumptionEnabled = false;
                        return disableMessageConsumption();
                    } else if (!messageConsumptionEnabled && enableMessageConsumption) {
                        messageConsumptionEnabled = true;
                    }
                    return Completable.complete();
                }));
    }

    /**
     * Indicate if app startup has completed.
     *
     * @return true if app startup is complete, else false
     */
    public boolean isAppStartUpComplete() {
        return appStartupComplete.get();
    }

    /**
     * Indicate if message consumption is enabled.
     *
     * @return messageConsumptionEnabled boolean
     */
    public boolean messageConsumptionEnabled() {
        return messageConsumptionEnabled;
    }

    /**
     * Get the singleton instance of the Pipeline Manager Registry.
     *
     * @return INSTANCE
     */
    public static MPFMessagePipelineManagerRegistry getInstance() {
        return INSTANCE;
    }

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
     * Update the module context for any pipeline managers with moduleContexts of manifests that are no longer deployed.
     *
     * @param currentDeployment List of currently deployed modules
     */
    public void updateModuleContexts(List<ModuleContext> currentDeployment) {
        tlMessagePipelineManagers.forEach((appName, manager) -> {
            String manifestId = manager.getModuleContext().getManifestId();
            if (currentDeployment.stream().anyMatch(moduleContext -> appName.equals(moduleContext.getApplicationName())
                    && manifestId.equals(moduleContext.getManifestId()))) {
                manager.getContextLogger().info("Manifest {}, which is associated with the TLMessagePipelineManager "
                        + "for app {}, is still active", manifestId, appName);
            } else {
                Optional<ModuleContext> newModuleContext = currentDeployment.stream()
                        .filter(mc -> appName.equals(mc.getApplicationName())).findFirst();
                if (newModuleContext.isPresent()) {
                    manager.getContextLogger().info("Manifest {}, which is associated with the "
                            + "TLMessagePipelineManager for app {}, is no longer active. The moduleContext will be "
                            + "updated to manifest {}", manifestId, appName, newModuleContext.get().getManifestId());
                    manager.updateModuleContextAndLogger(newModuleContext.get());
                } else {
                    manager.getContextLogger().warn("Unable to find a deployed ModuleContext for app {}. "
                            + "The TLMessagePipelineManager's ModuleContext will remain stale until a new manifest "
                            + "is deployed.", appName);
                    manager.markModuleContextStale();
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
        tlMessagePipelineManagers.computeIfAbsent(moduleContext.getApplicationName(), name -> {
            contextLogger.info("Creating TLMessagePipelineManager for app [{}]", moduleContext.getApplicationName());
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
     * Inform the pipeline manager registry that a manifest deployment finished in error
     *
     * @param appNames  Affected modules
     * @param err       Error in module deployment
     * @return Completable
     */
    public Completable deploymentFinishedInError(Set<String> appNames, Throwable err) {
        return Observable.fromIterable(appNames)
                .flatMapCompletable(appName -> Optional.ofNullable(tlMessagePipelineManagers.get(appName))
                        .map(pipelineManager -> {
                            pipelineManager.getContextLogger().error(String.format("Error encountered during "
                                    + "deployment of application: %s. Message consumption "
                                    + "will be stopped for this pod until there is a successful deployment "
                                    + "of the failed application and module", appName), err);
                            failedDeployments.add(appName);
                            pipelineManager.setDeploymentErrorShutdown();
                            return pipelineManager.disable();
                        }).orElse(Completable.complete()));
    }

    /**
     * Signal the pipeline manager to resume pipelines after deployment if the manager exists
     *
     * @param appName Module to resume manager for
     * @return Completable
     */
    private Completable resumePipelinesAfterDeployment(String appName) {
        return Optional.ofNullable(tlMessagePipelineManagers.get(appName))
                .map(manager -> {
                    if (failedDeployments.contains(appName)) {
                        manager.getContextLogger().info("Successful deployment for application: {}. "
                                + "MessagePipeline will restart", appName);
                        failedDeployments.remove(appName);
                        manager.clearDeploymentError();
                        return Completable.complete();
                    } else {
                        manager.getContextLogger().info("Match not found for app: {}", appName);
                    }
                    return manager.resumePipelinesAfterDeployment(appStartupComplete.get());
                })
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

    /**
     * Disable message consumption when deployment configuration enableMessageConsumption == false.
     *
     * @return Completable
     */
    private Completable disableMessageConsumption() {
        return Observable.fromIterable(tlMessagePipelineManagers.values())
                .flatMapCompletable(TLMessagePipelineManager::disable);
    }

    /**
     * Compute the current total estimated memory consumption for messages.
     *
     * @return Estimated total used memory in bytes
     */
    public long computeTotalUsedPayloadSize() {
        long size = messageToMemoryConsumed.values().stream()
                .reduce(0L, Long::sum);
        return size;
    }

    /**
     * Remove a message from the memoryAllocationQueue.
     *
     * @param key format 's3VersionId-applicationName'
     */
    public void removeMessageFromQueue(String key) {
        messageToMemoryConsumed.remove(key);
    }

    /**
     * Check if adding the payload to the queue would exceed the configured capacity.
     *
     * @param payloadSize Message payload size
     * @param key         format 's3VersionId-applicationName'
     * @param logger      ContextLogger
     * @param tlContext   the context, used to determine the value of throttling feature flag.
     * @return true if there is room for the payload (or throttling disabled), false otherwise
     */
    public synchronized boolean checkAndUpdateSize(long payloadSize, String key, ContextLogger logger,
                                                   TLContext tlContext) {
        long currentTotalSize = computeTotalUsedPayloadSize();
        long totalSize = currentTotalSize + payloadSize;
        long maxMemory = getMaxConfiguredMemory();
        logger.debug(() -> String.format("Current memory limit: %,d Payload size: %,d "
                + " Computed payload and current allocation: %,d", maxMemory, payloadSize, totalSize));

        if (totalSize > maxMemory) {
            if (isThrottlingDisabled(tlContext)) {
                logger.info("Payload of size {} is too big for current memory allocation ({}%%)"
                        + " but throttling not enabled.", payloadSize, getMessageMemoryConsumptionPercentage());
                // fall through
            } else {
                logger.warn("Payload of size {} is too big for current memory allocation.", payloadSize);
                return false;
            }
        }
        messageToMemoryConsumed.put(key, payloadSize);
        return true;
    }

    /**
     * Check if the message is present in messageToMemoryConsumed Map which means that message is throttled
     *
     * @param key   format 's3VersionId-applicationName'
     * @return true if message was throttled and not opt out.
     */
    public boolean hasMessageBeenThrottled(String key) {
        return messageToMemoryConsumed.containsKey(key);
    }

    /**
     * Get the max configured memory for MPF.
     *
     * @return max memory
     */
    public long getMaxConfiguredMemory() {
        int percent = getMessageMemoryConsumptionPercentage();
        return Math.round(Runtime.getRuntime().maxMemory() * percent / 100.0);
    }

    /**
     * Get the max percentage of memory that may be devoted to message processing.  This will either come from the mpf
     * configuration settings inside the kernel configuration or a default value of 20 will be used.
     *
     * @return The max percentage of memory that may be devoted to message processing.
     */
    public int getMessageMemoryConsumptionPercentage() {
        return Optional.ofNullable(mpfConfig)
                .map(MpfConfigurationSettingTypeDefinition::getMessageMemoryConsumptionPercentage)
                .map(percent -> Math.min(Math.max(percent, 0), 100))
                .orElse(DEFAULT_MAX_MESSAGE_MEMORY_PERCENTAGE);
    }

    /**
     * Return true if throttling is disabled by feature flag, false otherwise.  Default is "enabled" if no
     * feature flag is present.
     *
     * @param tlContext the context used to consult the feature toggle client.  If null or not instanceof DnpContext
     *                  or DnpContextRx, then false will be returned without calling the FT client.
     * @return true if throttling is disabled, false otherwise.
     */
    private boolean isThrottlingDisabled(TLContext tlContext) {
        if (tlContext instanceof DnpContext) {
            return FeatureToggleClient.check(TL_902_DISABLE_MPFMESSAGE_THROTTLING, DEFAULT_THROTTLING_DISABLED,
                    (DnpContext) tlContext);
        } else if (tlContext instanceof DnpContextRx) {
            return FeatureToggleClient.check(TL_902_DISABLE_MPFMESSAGE_THROTTLING, DEFAULT_THROTTLING_DISABLED,
                    (DnpContextRx) tlContext);
        } else if (tlContext instanceof DnpContextJs) {
            return FeatureToggleClient.check(TL_902_DISABLE_MPFMESSAGE_THROTTLING, DEFAULT_THROTTLING_DISABLED,
                    ((DnpContextJs) tlContext).contextRx());
        }

        return DEFAULT_THROTTLING_DISABLED;
    }
}
