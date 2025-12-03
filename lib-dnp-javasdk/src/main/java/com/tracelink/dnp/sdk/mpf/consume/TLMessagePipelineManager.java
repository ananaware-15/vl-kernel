/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ParallelSqsConsumer;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.SqsPartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MetricUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.doesConsumerRecordContainHeader;

/**
 * The class for message pipeline manager, it is responsible for starting and stopping message pipelines,
 * and updating the message pipelines if there are any configuration changes
 */
public class TLMessagePipelineManager {
    private final Map<String, TLMessagePipeline> messagePipelines = new ConcurrentHashMap<>();
    private final TLMessageHandlerRegistry messageHandlerRegistry;
    private final MPFConfigRetriever mpfConfigRetriever;
    private final MPFSqsClient mpfSqsClient;
    private SqsPartitionQueueManager sqsPartitionQueueManager;
    private ParallelSqsConsumer parallelSqsConsumer;
    private ModuleContext moduleContext;
    private ContextLogger contextLogger;
    private TLContext tlContext;
    private final Vertx vertx;
    private MPFContextReqsCarrier contextReqs;
    private String deadletterQueueTopicName = "";
    private ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType applicationType;
    private final AtomicBoolean started = new AtomicBoolean(false);
    protected static final long CONFIG_CHECK_INTERVAL_MS = 30000;
    private final AtomicBoolean deploymentInProgress = new AtomicBoolean(true);
    private final AtomicBoolean moduleContextIsStale = new AtomicBoolean(false);
    private final AtomicInteger consecutiveEmptyPollResponses = new AtomicInteger(0);
    private final AtomicBoolean sqsBackoffInProgress = new AtomicBoolean(true);
    private final AtomicBoolean deploymentErrorShutdown = new AtomicBoolean(false);
    private final AtomicBoolean isStartupComplete = new AtomicBoolean(false);
    public static final int DEFAULT_SQS_INITIAL_DELAY_IN_SECONDS = 10;
    public static final int DEFAULT_SQS_RETRIES = 3;
    public static final long DEFAULT_SQS_POLL_INTERVAL_IN_MS = 10000L;
    public static final int DEFAULT_SQS_RESUME_AFTER_EMPTY_POLLS = 5;
    private static MpfSqsConfigurationTypeDefinition mpfSqsConfig;
    public static final MpfSqsConfigurationTypeDefinition DEFAULT_MPF_SQS_CONFIGURATION =
            new MpfSqsConfigurationTypeDefinition()
            .withMpfSqsInitialDelayInSeconds(DEFAULT_SQS_INITIAL_DELAY_IN_SECONDS)
            .withMpfSqsRetries(DEFAULT_SQS_RETRIES)
            .withMpfSqsPollIntervalInMs(DEFAULT_SQS_POLL_INTERVAL_IN_MS)
            .withMpfSqsResumeAfterEmptyPolls(DEFAULT_SQS_RESUME_AFTER_EMPTY_POLLS);
    private boolean isParallelConsumerEnabled = false;
    private long configCheckTimerId = 0;
    private long sqsPollTimerId = 0;

    /**
     * The constructor for TLMessagePipelineManager
     *
     * @param moduleContext          module context
     * @param vertx                  vertx
     * @param messageHandlerRegistry Registry of all the message handlers for the app
     */
    public TLMessagePipelineManager(ModuleContext moduleContext, Vertx vertx,
                                    TLMessageHandlerRegistry messageHandlerRegistry) {
        updateModuleContextAndLogger(moduleContext);
        this.vertx = vertx;
        this.mpfConfigRetriever = MPFConfigRetriever.getInstance();
        this.messageHandlerRegistry = messageHandlerRegistry;
        this.mpfSqsClient = new MPFSqsClient(this);
    }

    public void setTLContext(TLContext tlContext) {
        this.tlContext = tlContext;
    }

    public TLContext getTLContext() {
        return tlContext;
    }

    /**
     * Update the PipelineManager's ModuleContext and ContextLogger
     *
     * @param moduleContext ModuleContext to update with
     */
    protected void updateModuleContextAndLogger(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());
        contextLogger.info("Updated moduleContext for TLMessagePipelineManager for app: {}",
                moduleContext.getApplicationName());
        moduleContextIsStale.set(false);
        if (this.mpfSqsClient != null) {
            this.mpfSqsClient.handleUpdateModuleContext(moduleContext);
        }
    }

    /**
     * Mark the module context associated with this manager as stale/not stale.
     */
    protected void markModuleContextAsStale(boolean markAsStale) {
        moduleContextIsStale.set(markAsStale);
    }

    protected boolean hasMessagePipelines() {
        return !messagePipelines.isEmpty();
    }

    public List<TLMessagePipeline> getMessagePipelines() {
        return Lists.newArrayList(messagePipelines.values());
    }

    /**
     * The method to start TLMessagePipelineManager
     *
     * @param contextReqs - Required objects to create a context
     * @param appName     - app used for finding configs.
     * @return Completable
     */
    public synchronized Completable start(MPFContextReqsCarrier contextReqs, String appName) {
        contextLogger.debug(() -> "Pipeline Manager start gets called for " + appName);
        return Single.fromCallable(() -> started.compareAndSet(false, true))
                .flatMapCompletable(pipelineNotStarted -> {
                    if (pipelineNotStarted) {
                        contextLogger.debug(() -> "Starting message pipeline for app " + appName);
                        if (!contextReqs.allNotNull()) {
                            contextLogger.warn(() -> "Starting pipeline manager with missing items: "
                                    + contextReqs.missing());
                        }
                        this.contextReqs = contextReqs;
                        return getMessagePipelineConfigs(appName)
                                .switchIfEmpty(Maybe.defer(() -> {
                                    contextLogger.warn("Unable to retrieve message pipeline info from Redis for "
                                            + "app {}. The pipeline manager will continue polling for data", appName);
                                    return Maybe.empty();
                                }))
                                .flatMap(messagePipelineConfigs -> defineSqsQueues(messagePipelineConfigs)
                                        .andThen(Maybe.defer(() -> Maybe.just(messagePipelineConfigs))))
                                .flatMapObservable(Observable::fromIterable)
                                .map(messagePipeline ->
                                        createMessagePipeline(messagePipeline, deadletterQueueTopicName))
                                .flatMapCompletable(pipeline -> {
                                    if (MPFMessagePipelineManagerRegistry.getInstance()
                                                    .messageConsumptionEnabled()) {
                                        return startAndStoreMessagePipeline(pipeline)
                                                .doOnError(err -> {
                                                    started.set(false);
                                                    contextLogger.error("Failed to start message pipeline", err);
                                                });
                                    } else {
                                        contextLogger.info("Consumption is paused. Not starting pipeline");
                                        return Completable.complete();
                                    }
                                })
                                .doOnComplete(() -> {
                                    configCheckTimerId = vertx.setTimer(CONFIG_CHECK_INTERVAL_MS, timerId ->
                                            checkAndConfigChange(appName)
                                                    .doOnError(err -> contextLogger.error("Failed to check and "
                                                            + "apply pipeline config for " + appName, err))
                                                    .subscribeOn(Schedulers.io())
                                                    .subscribe());
                                    contextLogger.info("Successfully started message pipeline manager for "
                                            + "app {}", appName);
                                    mpfSqsConfig = mpfSqsConfig == null ? DEFAULT_MPF_SQS_CONFIGURATION : mpfSqsConfig;
                                    sqsPollTimerId = vertx.setTimer(mpfSqsConfig.getMpfSqsPollIntervalInMs(),
                                            timerId -> pollSqs());
                                })
                                .doOnError(err -> {
                                    started.set(false);
                                    contextLogger.error("Failed to start message pipeline manager", err);
                                });
                    } else {
                        return Completable.complete();
                    }
                });
    }

    /**
     * Define SQS queues (if needed) for the app on startup.
     * If failure occurs will retry (default 5 times), setting liveness to false once retries are exceeded.
     *
     * @param messagePipelineConfigs Message pipeline configs containing SQS configs for queues to define.
     * @return Completable
     */
    private Completable defineSqsQueues(
            List<ActionFetchAppMessageInfoMessagePipelineTypeDef> messagePipelineConfigs) {
        long maxRetryCount = EnvironmentUtils.getDefaultAppConfigExceptionRetryCount();
        ExponentialRetryRx backoff = ExponentialRetryRx.builder()
                .withExponentialDelay(
                        EnvironmentUtils.getDefaultAppConfigExceptionRetryInitialDelayMs(), 1.5)
                .withMaximumRetryCount(maxRetryCount)
                .withDoOnError((ex, retryCount) ->
                        contextLogger.warn(String.format("Failed to define SQS queues for app [%s], retry %d/%d",
                                moduleContext.getApplicationName(), retryCount, maxRetryCount), ex))
                .build();
        return Completable.defer(() -> mpfSqsClient.defineSqsQueues(messagePipelineConfigs))
                .retryWhen(backoff)
                .doOnError(err -> LivenessManager.getInstance().setAliveStatusFalse(
                        String.format("Failed to define SQS queues for app %s on startup",
                                moduleContext.getApplicationName())));
    }

    protected void pollSqs() {
        Optional<TLMessagePipeline> pipeline = messagePipelines.values().stream().findFirst();
        if (MPFMessagePipelineManagerRegistry.getInstance().messageConsumptionEnabled() && pipeline.isPresent()
                && (BooleanUtils.isNotTrue(pipeline.get().getConfig().getIsParallelConsumerEnabled())
                || Objects.isNull(pipeline.get().getConfig().getParallelConsumer()))) {
            pollSqsAndResume(pipeline.get())
                    .doFinally(() -> sqsPollTimerId =
                            vertx.setTimer(mpfSqsConfig.getMpfSqsPollIntervalInMs(), timerId -> pollSqs()))
                    .subscribeOn(Schedulers.io())
                    .subscribe();
        } else {
            sqsPollTimerId = vertx.setTimer(mpfSqsConfig.getMpfSqsPollIntervalInMs(), timerId -> pollSqs());
        }
    }

    /**
     * Poll SQS. If no messages try to resume. If consumed max number of messages, poll again.
     *
     * @param pipeline Message pipeline polling SQS
     * @return Completable once next poll will be after a delay.
     */
    protected Completable pollSqsAndResume(TLMessagePipeline pipeline) {
        return pipeline.pollSqsOnce().flatMapCompletable(pollSizes -> {
            if (pollSizes.stream().allMatch(pollSize -> pollSize == 0)) {
                return resumeKafkaPollingIfNeeded();
            } else {
                consecutiveEmptyPollResponses.set(0);
                if (pollSizes.stream().allMatch(pollSize ->
                        pollSize >= pipeline.getMaxNumberSqsMessages())) {
                    return pollSqsAndResume(pipeline);
                }
            }
            return Completable.complete();
        });
    }

    /**
     * The method to stop TLMessagePipelineManager
     *
     * @return a Completable
     */
    public Completable stop() {
        return Single.fromCallable(messagePipelines::values)
                .observeOn(Schedulers.io())
                .flatMapCompletable(pipelines ->
                        Observable.fromIterable(messagePipelines.values())
                                .doOnNext(pipeline -> contextLogger.info(
                                        "Starting to close Message Pipeline {}", pipeline.getName()))
                                .flatMapCompletable(this::shutdownAndDeleteMessagePipeline))
                .doOnComplete(() -> contextLogger.info("Completed Message Pipeline Manager shutdown"));
    }

    /**
     * The method to stop TLMessagePipelineManager and cancel its timers.
     *
     * @return a Completable
     */
    public Completable stopAndCancelTimers() {
        contextLogger.info("Cancelling timers for TLMessagePipelineManager");
        vertx.cancelTimer(configCheckTimerId);
        vertx.cancelTimer(sqsPollTimerId);
        Optional.ofNullable(parallelSqsConsumer).ifPresent(ParallelSqsConsumer::stop);
        Optional.ofNullable(sqsPartitionQueueManager).ifPresent(SqsPartitionQueueManager::stop);
        return stop();
    }

    /**
     * Disable the message pipeline temporarily
     *
     * @return Completable
     */
    protected Completable disable() {
        return Observable.fromIterable(messagePipelines.values())
                .doOnSubscribe(disposable -> contextLogger.info("Disabling Message Pipeline"))
                .doOnComplete(() -> contextLogger.info("Completed Message Pipeline disabling"))
                .subscribeOn(Schedulers.io())
                .flatMapCompletable(this::shutdownAndDeleteMessagePipeline);
    }

    private Maybe<List<ActionFetchAppMessageInfoMessagePipelineTypeDef>> getMessagePipelineConfigs(String appName) {
        return Try.ofNullable(appName)
                .toSingle()
                .doOnError(err -> contextLogger.error("App name is empty", err))
                .flatMapMaybe(mpfConfigRetriever::getConfigForAppMessageInfo)
                .doOnSuccess(appMessageInfo -> contextLogger.debug("appMessageInfo is {}", appMessageInfo))
                .doOnError(err -> contextLogger.error("Failed to get app message info", err))
                .map(appMessageInfo -> {
                    applicationType = appMessageInfo.getApplicationType();
                    deadletterQueueTopicName = appMessageInfo.getDeadLetterQueue();
                    return appMessageInfo;
                })
                .map(ActionFetchAppMessageInfoAppMessageInfoTypeDef::getMessagePipelineList)
                .doOnSuccess(messagePipelineList ->
                        contextLogger.debug(() -> "messagePipelineList size is "
                                + messagePipelineList.size()));
    }

    private TLMessagePipeline createMessagePipeline(
            ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline, String deadletterQueueTopicName) {
        mpfSqsConfig = messagePipeline.getMpfSqsConfiguration() == null
                ? DEFAULT_MPF_SQS_CONFIGURATION : messagePipeline.getMpfSqsConfiguration();
        isParallelConsumerEnabled = Objects.nonNull(messagePipeline.getIsParallelConsumerEnabled())
                && messagePipeline.getIsParallelConsumerEnabled();
        return new TLMessagePipeline(this, messagePipeline, deadletterQueueTopicName, mpfSqsClient);
    }

    /**
     * Starts and stores a new message pipeline. DOES NOT clear start pause by default. Initial pipeline startup
     * should be cleared by the startup complete signal from the kernel. Should only be called directly for the initial
     * pipeline startup. Additional pipelines should use startAndStoreMessagePipelineAfterStartup() which will check
     * both deployment and start up statuses and add/clear appropriate pause types.
     *
     * @param tlMessagePipeline Pipeline to start and store
     * @return Completable
     */
    private Completable startAndStoreMessagePipeline(TLMessagePipeline tlMessagePipeline) {
        return tlMessagePipeline.start()
                .doOnError(err -> contextLogger.error("Failed to start message pipeline {}",
                        tlMessagePipeline.getName(), err))
                .doOnComplete(() -> messagePipelines.put(tlMessagePipeline.getName(), tlMessagePipeline));
    }

    /**
     * Called to start any additional pipelines after startup. Will check deploymentInProgress boolean to determine if
     * the new pipeline should have a deployment pause type added and add, if necessary. Will check manager's
     * appStartupComplete boolean to determine whether start pause should be cleared or not and then clears it, if
     * needed.
     *
     * @param tlMessagePipeline     Pipeline to start and store
     * @return Completable
     */
    private Completable startAndStoreMessagePipelineAfterStartup(TLMessagePipeline tlMessagePipeline) {
        return startAndStoreMessagePipeline(tlMessagePipeline)
                .andThen(Completable.defer(() -> deploymentInProgress.get()
                        ? tlMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT)
                        : Completable.fromAction(() ->
                        tlMessagePipeline.clearPauseType(TLMessagePipeline.PauseType.DEPLOYMENT))))
                .doOnComplete(() -> {
                    if (!sqsBackoffInProgress.get()) {
                        tlMessagePipeline.clearPauseType(TLMessagePipeline.PauseType.SQS_POLL);
                    }
                });
    }

    private Completable shutdownAndDeleteMessagePipeline(TLMessagePipeline tlMessagePipeline) {
        return tlMessagePipeline.shutdown()
                .doOnComplete(() -> contextLogger.info("Completed Message Pipeline shutdown {}",
                        tlMessagePipeline.getName()))
                .doOnError(err -> contextLogger.error("Failed to shutdown message pipeline {}",
                        tlMessagePipeline.getName()))
                .doOnEvent(ex -> messagePipelines.remove(tlMessagePipeline.getName()));
    }

    /**
     * Pauses all message pipelines from consuming messages, due to a deployment
     *
     * @return Completable
     */
    protected Completable pausePipelinesForDeployment() {
        return Completable.fromAction(() -> deploymentInProgress.set(true))
                .andThen(Completable.mergeDelayError(messagePipelines.values().stream()
                        .map(pipeline -> pipeline.pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT))
                        .collect(Collectors.toList())));
    }

    /**
     * Resumes all message pipeline message consumption after a deployment.
     *
     * @return Completable
     */
    protected Completable resumePipelinesAfterDeployment() {
        return Completable.fromAction(() -> {
            deploymentInProgress.set(false);
        }).andThen(Completable.mergeDelayError(messagePipelines.values().stream()
                .map(pipeline -> pipeline.resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT))
                .collect(Collectors.toList())))
                .doOnComplete(() -> {
                    if (isStartupComplete.compareAndSet(false, true)) {
                        consecutiveEmptyPollResponses.set(Objects.nonNull(mpfSqsConfig)
                                ? mpfSqsConfig.getMpfSqsResumeAfterEmptyPolls()
                                : DEFAULT_SQS_RESUME_AFTER_EMPTY_POLLS);
                    }
                });
    }

    void setDeploymentErrorShutdown() {
        deploymentErrorShutdown.set(true);
    }

    /**
     * Method which gets called every 5 seconds and checks for pipeline config changes for a give app.  It does this by
     * comparing what is currently in Redis and what is stored in messagePipelines member variable. If changes in
     * configuration are found, it will perform the creates / deletes / updates to bring the consumers into alignment
     * with configuration.  This method becomes a no-op if message consumption is globally disabled or if this pipeline
     * manager has a stale module context (signalling no manifests are deployed) or there was an error in deployment.
     *
     * @param appName the name of the app to check pipeline configuration changes for
     * @return Completable
     */
    protected Completable checkAndConfigChange(String appName) {
        return Single.fromCallable(() -> MPFMessagePipelineManagerRegistry.getInstance().messageConsumptionEnabled()
                && ! isModuleContextStale() && ! deploymentErrorShutdown.get())
                .flatMapCompletable(messageConsumptionEnabled -> {
                    if (messageConsumptionEnabled) {
                        return updateAllowPrometheusFallback()
                                .andThen(getPipelineLatestConfig(appName))
                                .flatMapCompletable(latestConfig -> {
                                    Pair<List<TLMessagePipeline>, List<TLMessagePipeline>> toBeCreatedUpdatedPair =
                                            getPipelinesToCreateAndUpdate(latestConfig);
                                    return modifyPipelineConfigs(getPipelineToDelete(latestConfig),
                                            toBeCreatedUpdatedPair.getLeft(), toBeCreatedUpdatedPair.getRight());
                                });
                    } else {
                        if (deploymentErrorShutdown.get()) {
                            DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
                            return Completable.fromAction(() -> metricRegistry.counter(TLMessagePipelineManager.class,
                                    MetricUtils.CONSUMER_DEPLOYMENT_ERROR_SHUTDOWN_COUNTER).increment());
                        }
                        return Completable.complete();
                    }
                })
                .doFinally(() -> configCheckTimerId = vertx.setTimer(CONFIG_CHECK_INTERVAL_MS, timerId ->
                        checkAndConfigChange(appName)
                                .doOnError(err -> contextLogger.error("Failed to check and apply "
                                        + "pipeline config for " + appName, err))
                                .subscribeOn(Schedulers.io())
                                .subscribe()));
    }

    /**
     * Updates the value of allowPrometheusFallback in the MPF Controller for each pipeline.
     * Useful when there is a change in pipeline manager that can affect this value
     *
     * @return Completable
     */
    private Completable updateAllowPrometheusFallback() {
        return Completable.fromAction(() -> {
            for (TLMessagePipeline messagePipeline : messagePipelines.values()) {
                messagePipeline.updateAllowPrometheusFallback();
            }
        });
    }

    /**
     * Delete, create, and update pipeline configs
     *
     * @param toBeDeleted list of pipelines to delete
     * @param toBeCreated list of pipelines to create
     * @param toBeUpdated list of pipelines to updated
     * @return Completable
     */
    private Completable modifyPipelineConfigs(List<TLMessagePipeline> toBeDeleted,
                                              List<TLMessagePipeline> toBeCreated,
                                              List<TLMessagePipeline> toBeUpdated) {
        Completable sqsQueueUpdateCompletable = CollectionUtils.isEmpty(toBeCreated)
                ? Completable.complete()
                : defineSqsQueues(toBeCreated.stream().map(TLMessagePipeline::getConfig)
                .collect(Collectors.toList()));

        Completable deleteCompletable = Observable.fromIterable(toBeDeleted)
                .flatMapCompletable(this::shutdownAndDeleteMessagePipeline);

        Completable createCompletable = Observable.fromIterable(toBeCreated)
                .flatMapCompletable(this::startAndStoreMessagePipelineAfterStartup);

        Completable updateCompletable = Observable.fromIterable(toBeUpdated)
                .flatMapCompletable(this::shutdownAndDeleteMessagePipeline);

        return sqsQueueUpdateCompletable
                .andThen(Completable.defer(() -> deleteCompletable
                        .andThen(createCompletable)
                        .andThen(updateCompletable)));
    }

    /**
     * Retrieve the latest pipeline configs from REDIS
     *
     * @param appName app name for which to get pipeline configs
     * @return latest pipeline configs from REDIS
     */
    private Maybe<Map<String, ActionFetchAppMessageInfoMessagePipelineTypeDef>> getPipelineLatestConfig(
            String appName) {
        return getMessagePipelineConfigs(appName)
                .map(messagePipeConfigs -> {
                    for (ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline : messagePipeConfigs) {
//                        messagePipeline.signalControllerToUpdateAllowPrometheusFallbackValue();
                    }
                    return messagePipeConfigs;
                })
                .map(messagePipeConfigs -> {
                    Map<String, ActionFetchAppMessageInfoMessagePipelineTypeDef> latestConfigs =
                            new HashMap<>();
                    for (ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline : messagePipeConfigs) {
                        latestConfigs.put(messagePipeline.getMessagePipelineName(), messagePipeline);
                    }
                    return latestConfigs;
                });
    }

    /**
     * Get list of pipelines that needs to be deleted
     *
     * @param latestConfigs latest pipeline configs
     * @return list of pipelines to be deleted
     */
    private List<TLMessagePipeline> getPipelineToDelete(
            Map<String, ActionFetchAppMessageInfoMessagePipelineTypeDef> latestConfigs) {
        List<TLMessagePipeline> toBeDeleted = new ArrayList<>();
        for (TLMessagePipeline tlMessagePipeline : this.messagePipelines.values()) {
            if (!latestConfigs.containsKey(tlMessagePipeline.getName())) {
                toBeDeleted.add(tlMessagePipeline);
            }
        }

        return toBeDeleted;
    }

    /**
     * Get list of pipelines that needs to be created or updated
     *
     * @param latestConfigs latest pipeline configs
     * @return pair of list of pipelines to be created and list of pipelines to be updated
     */
    private Pair<List<TLMessagePipeline>, List<TLMessagePipeline>> getPipelinesToCreateAndUpdate(
            Map<String, ActionFetchAppMessageInfoMessagePipelineTypeDef> latestConfigs) {
        List<TLMessagePipeline> toBeCreated = new ArrayList<>();
        List<TLMessagePipeline> toBeUpdated = new ArrayList<>();

        for (ActionFetchAppMessageInfoMessagePipelineTypeDef newConfig : latestConfigs.values()) {
            String pipelineName = newConfig.getMessagePipelineName();
            // Check for create
            if (!this.messagePipelines.containsKey(pipelineName)) {
                TLMessagePipeline messagePipelineToBeAdd = createMessagePipeline(newConfig,
                        deadletterQueueTopicName);
                toBeCreated.add(messagePipelineToBeAdd);
            } else {
                // For update
                TLMessagePipeline messagePipeline = messagePipelines.get(pipelineName);
                ActionFetchAppMessageInfoMessagePipelineTypeDef oldConfig = messagePipeline.getConfig();
                if (!oldConfig.equals(newConfig)) {
                    toBeUpdated.add(messagePipelines.get(pipelineName));
                }
            }
        }

        return Pair.of(toBeCreated, toBeUpdated);
    }

    /**
     * Pipelines will be paused and messages in s3 error will be batch sent to sqs
     *
     * @param messagesInError   kafka records to send to sqs
     * @return Completable
     */
    public Completable handleSqsRateLimitError(List<KafkaConsumerRecord<String, String>> messagesInError) {
        return Completable.fromAction(() -> Optional.ofNullable(parallelSqsConsumer)
                        .ifPresent(ParallelSqsConsumer::onMessageSentToSqs))
                .andThen(Completable.defer(this::pausePipelinesForSqsProcessing))
                .andThen(Completable.defer(() -> {
                    Map<Boolean, List<KafkaConsumerRecord<String, String>>> isSqsRecordMap =
                            messagesInError.stream().collect(Collectors.partitioningBy(record ->
                                    doesConsumerRecordContainHeader(record, RECEIPT_HANDLE_HEADER)));
                    return Completable.mergeDelayError(List.of(
                            mpfSqsClient.sendMessageBatchToSqs(isSqsRecordMap.get(false), false),
                            mpfSqsClient.changeMessageVisibilityBatch(isSqsRecordMap.get(true))
                                    .onErrorComplete()));
                }));
    }

    /**
     * Indicates whether or not the pipeline manager has received the startup complete signal from the kernel.
     *
     * @return false if app startup is complete, else true
     */
    public boolean isPausedForStartup() {
        return !isStartupComplete.get();
    }

    /**
     * Indicates whether or not the pipeline manager has finished processing sqs messages
     *
     * @return true if app sqs processing is complete, else false
     */
    public boolean isPausedForSqsProcessing() {
        return sqsBackoffInProgress.get();
    }

    /**
     * Determine if the pod is in the process of shutting down.
     *
     * @return True if the pod is shutting down. False if it is not shutting down.
     */
    public static boolean isPodShuttingDown() {
        return TLLauncher.isShutdownInProgress() || !LivenessManager.getInstance().getLivenessStatus().getIsAlive();
    }

    /**
     * Indicate whether the pipeline managers module context is stale or not.
     *
     * @return true if ModuleContext is stale, else false
     */
    protected boolean isModuleContextStale() {
        return moduleContextIsStale.get();
    }

    /**
     * Get the pipeline manager's moduleContext
     *
     * @return ModuleContext
     */
    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    /**
     * Get the pipeline manager's ContextLogger
     *
     * @return ContextLogger
     */
    public ContextLogger getContextLogger() {
        return contextLogger;
    }

    /**
     * Get the pipeline manager's MPF SQS client
     *
     * @return MPFSqsClient
     */
    public MPFSqsClient getMpfSqsClient() {
        return mpfSqsClient;
    }

    /**
     * Get the pipeline manager's parallel consumer for SQS messages
     *
     * @return ParallelSqsConsumer
     */
    public ParallelSqsConsumer getParallelSqsConsumer() {
        return parallelSqsConsumer;
    }

    /**
     * Create a new parallel SQS consumer if one doesn't exist.
     *
     * @return Parallel SQS consumer for the pipeline manager.
     */
    public ParallelSqsConsumer createParallelSqsConsumerIfNeeded() {
        if (Objects.isNull(this.parallelSqsConsumer)) {
            this.parallelSqsConsumer = new ParallelSqsConsumer(this);
        }
        return this.parallelSqsConsumer;
    }

    /**
     * Get the pipeline manager's partition queue manager for SQS messages
     *
     * @return SqsPartitionQueueManager
     */
    public SqsPartitionQueueManager getSqsPartitionQueueManager() {
        return sqsPartitionQueueManager;
    }

    /**
     * Create a new SQS partition queue manager if one doesn't exist.
     *
     * @return SQS Partition Queue Manager for the pipeline manager.
     */
    public SqsPartitionQueueManager createSqsPartitionQueueManagerIfNeeded() {
        if (Objects.isNull(this.sqsPartitionQueueManager)) {
            this.sqsPartitionQueueManager = new SqsPartitionQueueManager(this);
        }
        return this.sqsPartitionQueueManager;
    }

    /**
     * Get the pipeline manager's Vertx
     *
     * @return Vertx
     */
    public Vertx getVertx() {
        return vertx;
    }

    /**
     * Get the pipeline manager's ContextReqs
     *
     * @return MPFContextReqsCarrier
     */
    public MPFContextReqsCarrier getContextReqs() {
        return contextReqs;
    }

    /**
     * Get the pipeline manager's message handler registry
     *
     * @return TLMessageHandlerRegistry
     */
    public TLMessageHandlerRegistry getMessageHandlerRegistry() {
        return messageHandlerRegistry;
    }

    /**
     * USED FOR UNIT TESTING ONLY
     * ContextReqs will be set in the start() method
     *
     * @param contextReqs MPFContextReqsCarrier
     */
    public void setContextReqs(MPFContextReqsCarrier contextReqs) {
        this.contextReqs = contextReqs;
    }

    /**
     * Pause pipelines for sqs message processing
     *
     * @return Completable
     */
    protected Completable pausePipelinesForSqsProcessing() {
        contextLogger.debug(() -> "Pausing " + messagePipelines.size() + " pipelines for sqs message processing");
        consecutiveEmptyPollResponses.set(0);
        return Completable.mergeDelayError(messagePipelines.values().stream()
                        .map(pipeline -> pipeline.pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL))
                        .collect(Collectors.toList()))
                .doOnComplete(() -> {
                    contextLogger.info("Kafka polling paused for all consumers");
                }).doOnEvent(err -> {
                    sqsBackoffInProgress.set(true);
                    consecutiveEmptyPollResponses.set(0);
                    if (Objects.nonNull(err)) {
                        contextLogger.warn("Error pausing pipelines for SQS processing", err);
                    }
                });
    }

    /**
     * Increment the consecutiveEmptyPollResponses counter and determine if kafka polling should be resumed. If it
     * should, it will clear the SQS_POLL pauseType on all pipelines to resume consuming from kafka.
     *
     * @return Completable
     */
    protected Completable resumeKafkaPollingIfNeeded() {
        if (!sqsBackoffInProgress.get()) {
            return Completable.complete();
        }

        return Single.fromCallable(() -> {
            int consecutiveEmptyPolls = consecutiveEmptyPollResponses.addAndGet(1);
            contextLogger.info("Received empty poll response. This is consecutive empty poll number {}",
                    consecutiveEmptyPolls);
            // TODO TL-17661 need to account for multiple pipelines
            int configuredResumeAfterEmptyPolls = Objects.nonNull(mpfSqsConfig)
                    ? mpfSqsConfig.getMpfSqsResumeAfterEmptyPolls()
                    : DEFAULT_SQS_RESUME_AFTER_EMPTY_POLLS;
            return configuredResumeAfterEmptyPolls <= consecutiveEmptyPolls;
        }).flatMapCompletable(maxEmptyPollsExceeded -> {
            if (maxEmptyPollsExceeded) {
                return resumePipelinesAfterSqsBackoff();
            }
            return Completable.complete();
        });
    }

    /**
     * Resumes all message pipeline message consumption after no longer processing SQS messages
     *
     * @return Completable
     */
    public Completable resumePipelinesAfterSqsBackoff() {
        contextLogger.info("Max empty SQS poll responses exceeded. Resuming kafka message consumption");
        int emptyPolls = consecutiveEmptyPollResponses.get();
        return Completable.fromAction(() -> {
            sqsBackoffInProgress.set(false);
            consecutiveEmptyPollResponses.set(0);
        }).andThen(Completable.defer(() -> Completable.mergeDelayError(messagePipelines.values().stream()
                        .map(pipeline -> pipeline.resumeAllConsumers(TLMessagePipeline.PauseType.SQS_POLL))
                        .collect(Collectors.toList()))))
                .doOnComplete(() -> {
                    if (!sqsBackoffInProgress.get()) {
                        contextLogger.info("Kafka polling resumed for all consumers");
                    } else {
                        contextLogger.info("Kafka polling was paused while resuming");
                    }
                })
                .doOnError(err -> {
                    sqsBackoffInProgress.set(true);
                    consecutiveEmptyPollResponses.set(emptyPolls);
                    contextLogger.error("Failed to resume consumers from SQS poll: ", err);
                }).onErrorComplete();
    }

    /**
     * Get the Application Type
     *
     * @return ApplicationType enum value
     */
    public ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType getApplicationType() {
        return applicationType;
    }
}
