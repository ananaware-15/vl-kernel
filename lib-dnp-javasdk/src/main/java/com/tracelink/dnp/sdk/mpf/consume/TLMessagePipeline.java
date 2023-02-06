/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.MessagePipeline;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.ResourceCircuitBreakerMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.check.ModuleHealthCheckMonitor;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * The class for message pipeline
 */
public class TLMessagePipeline {
    private final Vertx vertx;
    private ModuleContext moduleContext;
    private final MessagePipeline config;
    private ContextLogger contextLogger;
    private final String name;
    private final int numberOfConsumers;
    private final long shutdownCheckMaxWaitingTime;
    private final TLMessageHandlerRegistry messageHandlerRegistry;
    private ModuleHealthCheckMonitor moduleHealthCheckMonitor;

    private final Map<PauseType, Integer> activePauseTypes = new HashMap<>();
    private boolean areConsumersPaused;
    private long healthCheckTimerId;
    private static final String BYPASS_HEALTH_CHECK_PAUSE_CONFIG_KEY = "bypassHealthCheckPause";
    private static final boolean BYPASS_HEALTH_CHECK_PAUSE_DEFAULT = false;

    private final MPFKafkaConfig consumerConfig;
    // List of mpfConsumers
    private final List<TLKafkaConsumer> mpfKafkaConsumers;
    private final MPFContextReqsCarrier contextReqs;
    // a 30-second buffer
    private static final int SHUTDOWN_WAIT_BUFFER_MS = 30 * 60 * 1000;

    /**
     * The constructor for TLMessagePipeline
     *
     * @param vertx                    vertx
     * @param moduleContext            module context
     * @param config                   MessagePipeline config
     * @param deadletterQueueTopicName the deadletter queue topic name
     * @param messageHandlerRegistry   Registry of all the app's message handlers
     * @param contextLogger            context logger
     * @param contextReqs              Required objects to create a context
     */
    public TLMessagePipeline(Vertx vertx, ModuleContext moduleContext,
                             MessagePipeline config, String deadletterQueueTopicName,
                             TLMessageHandlerRegistry messageHandlerRegistry, ContextLogger contextLogger,
                             MPFContextReqsCarrier contextReqs) {
        this.vertx = vertx;
        this.moduleContext = moduleContext;
        this.config = config;
        this.messageHandlerRegistry = messageHandlerRegistry;
        this.contextLogger = contextLogger;
        this.name = config.getMessagePipelineName();
        //TODO Message pipeline is in scope of app,
        // number of consumers need to be divided by the number of modules
        this.numberOfConsumers = config.getNumberOfConsumers();
        this.consumerConfig = createMPFKafkaConfig(config, deadletterQueueTopicName);
        this.shutdownCheckMaxWaitingTime = consumerConfig.getConsumerPollIntervalMs()
                + consumerConfig.getMaxMessageProcessingTimeInMins() * 60L * 1000L
                + SHUTDOWN_WAIT_BUFFER_MS;
        this.mpfKafkaConsumers = new ArrayList<>();
        this.contextReqs = contextReqs;

        // Set the DEPLOYMENT pause to 1 and sets areConsumersPaused to true since the pipeline is created after the
        // pause is normally invoked. This will only affect the initial startup when a pod is first started/restarted.
        this.areConsumersPaused = true;
        Arrays.stream(PauseType.values())
                .forEach(value -> {
                    contextLogger.info("TLMessagePipeline() Adding pauseType: {}", value.name());
                    activePauseTypes.put(value, 0);
                });
        contextLogger.info("Adding start pause");
        activePauseTypes.put(PauseType.START, 1);
    }

    private MPFKafkaConfig createMPFKafkaConfig(MessagePipeline config, String deadletterQueueTopicName) {
        Set<String> kafkaTopics = config
                .getTopicsToPoll()
                .stream()
                .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                .collect(Collectors.toSet());

        return new MPFKafkaConfig()
                .withConsumerMaxPollRecords(config.getConsumerMaxPollRecords())
                .withConsumerPollIntervalMs(config.getConsumerPollIntervalMs())
                .withMaxMessageProcessingTimeInMins(config.getMaxMessageProcessingTimeInMins())
                .withConsumerGroupName(this.name)
                .withTopicsToPoll(kafkaTopics)
                .withDeadletterQueueTopicName(deadletterQueueTopicName);
    }

    /**
     * The method to start message pipeline
     *
     * @param moduleContext ModuleContext to assign to pipeline
     * @return Completable
     */
    public Completable start(ModuleContext moduleContext) {
        contextLogger.debug("Message pipeline config: {}", config);
        contextLogger.debug("Consumer config: {}", consumerConfig);
        this.moduleContext = moduleContext;
        MPFS3Client mpfs3Client = new MPFS3Client(contextLogger, moduleContext, vertx);
        MPFController mpfController = new MPFController(vertx, moduleContext, contextReqs,
                messageHandlerRegistry, consumerConfig, mpfs3Client);
        for (int i = 0; i < numberOfConsumers; i++) {
            mpfKafkaConsumers.add(MPFKafkaConsumer.createConsumer(vertx, moduleContext,
                    consumerConfig, mpfController));
        }
        return startHealthCheckTimer()
                .andThen(startPolls());
    }

    /**
     * The method to shut down message pipeline
     *
     * @return Completable
     */
    public Completable shutdown() {
        return stopPolls()
                .timeout(shutdownCheckMaxWaitingTime, TimeUnit.MILLISECONDS)
                .doOnComplete(() -> {
                    contextLogger.info("Successfully shutdown the message pipeline.");
                    stopHealthCheckTimer();
                })
                .doOnError(err -> contextLogger.error("Fail to shutdown the message pipeline", err));
    }

    private Completable startPolls() {
        return Completable.defer(() -> {
            List<Completable> consumerStarts = mpfKafkaConsumers.stream()
                    .map(consumer -> consumer.startPoll(false))
                    .collect(Collectors.toList());

            return Completable.merge(consumerStarts);
        });
    }

    /**
     * Stop this pipeline's consumers from polling any more messages.
     *
     * @return Completable
     */
    private Completable stopPolls() {
        return Completable.defer(() -> {
            List<Completable> consumerStops = mpfKafkaConsumers.stream()
                    .map(TLKafkaConsumer::stopPoll)
                    .collect(Collectors.toList());

            return Completable.merge(consumerStops);
        });
    }

    /**
     * Pauses message consumption on all consumers for a given pause type.
     *
     * @param pauseType Type of the pause to pause for
     * @return Completable
     */
    Completable pauseAllConsumers(PauseType pauseType) {
        contextLogger.info("pauseAllConsumers() Adding pauseType: {}", pauseType.name());
        activePauseTypes.put(pauseType, activePauseTypes.get(pauseType) + 1);
        areConsumersPaused = true;

        contextLogger.info("Paused message consumption for app " + moduleContext.getAppName()
                + " due to " + pauseType.name());

        return Completable.mergeDelayError(mpfKafkaConsumers.stream()
                .map(TLKafkaConsumer::pauseMessageConsumption)
                .collect(Collectors.toList()));
    }

    /**
     * Resumes message consumption on all consumers and updates the manager's module contexts after deployment pause.
     *
     * @param moduleContext Module Context to update
     * @return Completable
     */
    Completable resumeAllConsumersAndUpdateModuleContext(ModuleContext moduleContext) {
        return Completable.defer(() -> {
            this.moduleContext = moduleContext;
            this.contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());
            return resumeAllConsumers(PauseType.DEPLOYMENT);
        });
    }

    /**
     * Resumes message consumption on all consumers for a given pause type.
     * If there are other pause types or more than one pause for the given pause type, consumption will not resume yet.
     *
     * @param pauseType Type of the pause to resume from
     * @return Completable
     */
    Completable resumeAllConsumers(PauseType pauseType) {
        activePauseTypes.entrySet()
                .stream()
                .filter(e -> e.getValue() > 0)
                .map(Map.Entry::getKey)
                .forEach(pt -> {
                    if (pt == pauseType) {
                        contextLogger.debug(() -> "Resuming message consumption for app " + moduleContext.getAppName()
                                + " after pause for " + pauseType.name());
                    }
                });

        clearPauseType(pauseType);
        areConsumersPaused = activePauseTypes.values().stream()
                .anyMatch(count -> count > 0);

        activePauseTypes.forEach((key, value) -> contextLogger.info("{} has a count of: {}", key.name(), value));

        activePauseTypes.entrySet()
                .stream()
                .filter(e -> e.getValue() > 0)
                .map(Map.Entry::getKey)
                .forEach(pt -> {
                    if (pt != PauseType.HEALTH_CHECK) {
                        contextLogger.info("Pause for: " + pt + " still active");
                    }
                });

        return areConsumersPaused
                ? Completable.complete()
                : Completable.mergeDelayError(mpfKafkaConsumers.stream()
                .map(TLKafkaConsumer::resumeMessageConsumption)
                .collect(Collectors.toList()));
    }

    /**
     * Clears pause of specific type.
     *
     * @param pauseType PauseType to clear
     */
    public void clearPauseType(PauseType pauseType) {
        contextLogger.info("Clearing pause type: {}", pauseType.name());
        activePauseTypes.put(pauseType, Math.max(activePauseTypes.get(pauseType) - 1, 0));
    }

    /**
     * Checks if message consumption for each consumer is properly resumed, and resumes the consumer if it is not.
     *
     * @return Completable
     */
    private Completable ensureAllConsumersAreResumed() {
        return Completable.mergeDelayError(mpfKafkaConsumers.stream()
                .map(mpfConsumer -> mpfConsumer.isMessageConsumptionPaused()
                        .flatMapCompletable(isMessageConsumptionPaused -> {
                            Completable response = Completable.complete();
                            if (isMessageConsumptionPaused) {
                                contextLogger.debug("Message consumer for app " + moduleContext.getAppName()
                                        + " should not still be paused. Resuming the consumer.");
                                response = mpfConsumer.resumeMessageConsumption();
                            }
                            return response;
                        })).collect(Collectors.toList()));
    }

    private Completable startHealthCheckTimer() {
        this.healthCheckTimerId = vertx.setPeriodic(moduleContext.getModuleHealthcheck().getMilliSecondFrequency(),
                id -> checkApplicationHealthCheck()
                        .subscribeOn(Schedulers.io())
                        .subscribe(() -> contextLogger.debug(() -> "Successfully checked application health checks. "
                                        + "Consumers are " + (areConsumersPaused ? "paused" : "running") + ". Health "
                                        + "checks are " + (isHealthy() ? "passing" : "failing")
                                        + ". Pauses are " + (getBypassHealthCheckConfigValue() ? "bypassed."
                                        : "not bypassed.")),
                                err -> contextLogger.error("Failed to check application health checks for whether "
                                                + "to pause/resume message consumption for app "
                                                + moduleContext.getAppName(),
                                        err)));
        contextLogger.info("Timer to check application health checks [{}] started, with frequency [{}] ms",
                healthCheckTimerId, moduleContext.getModuleHealthcheck().getMilliSecondFrequency());
        return checkApplicationHealthCheck();
    }

    private void stopHealthCheckTimer() {
        vertx.cancelTimer(this.healthCheckTimerId);
        contextLogger.info("Timer to check application health checks [{}] stopped", healthCheckTimerId);
    }

    private boolean isHealthy() {
        if (moduleHealthCheckMonitor == null) {
            moduleHealthCheckMonitor = ModuleCollection.getItem(moduleContext, ModuleHealthCheckMonitor.class);
        }

        return ResourceCircuitBreakerMonitor.getInstance().isHealthy()
                && Optional.ofNullable(moduleHealthCheckMonitor).map(ModuleHealthCheckMonitor::isHealthy).orElse(true);
    }

    private Completable checkApplicationHealthCheck() {
        Completable response = Completable.complete();
        if (isHealthy()) {
            if (areConsumersPaused) {
                response = resumeAllConsumers(PauseType.HEALTH_CHECK);
            } else { // Check if the consumers are still paused when they should be running. If they are, resume them.
                response = ensureAllConsumersAreResumed();
            }
        } else if (!getBypassHealthCheckConfigValue()) {
            if (!areConsumersPaused) {
                response = pauseAllConsumers(PauseType.HEALTH_CHECK);
            }
        } else {
            contextLogger.info("Health check is failing, but message processing pause is bypassed");
            if (areConsumersPaused) {
                response = resumeAllConsumers(PauseType.HEALTH_CHECK);
            } else { // Check if the consumers are still paused when they should be running. If they are, resume them.
                response = ensureAllConsumersAreResumed();
            }
        }
        return response;
    }

    private boolean getBypassHealthCheckConfigValue() {
        return (boolean) moduleContext.getConfigMap()
                .getOrDefault(BYPASS_HEALTH_CHECK_PAUSE_CONFIG_KEY, BYPASS_HEALTH_CHECK_PAUSE_DEFAULT);
    }

    public String getName() {
        return name;
    }


    public MessagePipeline getConfig() {
        return config;
    }

    /**
     * Clears out any deployment pauses from the constructor.
     * ONLY FOR USE IN UNIT TESTS.
     */
    void clearDeploymentPause() {
        activePauseTypes.put(PauseType.START, 0);
        areConsumersPaused = activePauseTypes.values().stream()
                .anyMatch(count -> count > 0);
    }

    enum PauseType {
        HEALTH_CHECK,
        DEPLOYMENT,
        START
    }
}
