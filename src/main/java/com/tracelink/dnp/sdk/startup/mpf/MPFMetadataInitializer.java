/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.startup.mpf;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.kafka.client.admin.TLKafkaClient;
import com.tracelink.kafka.client.admin.TLNewTopic;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.kafka.common.errors.TopicExistsException;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;

/**
 * Class to initialize MPF metadata needed for startup.
 *
 * Created 13JAN2022
 * @author jpowell
 */
public class MPFMetadataInitializer {
    private final Vertx vertx;
    private final String appName;
    private final String moduleName;
    private final ContextLogger contextLogger;
    private static TLKafkaClient kafkaClient;

    private static final String MODULE_MESSAGING_CLUSTER_ADMIN = "module-messaging-cluster-admin";

    // EM startup MPF data to initialize in Redis
    private static final String STARTUP_MESSAGE_TYPE_KEY = "environment-manager:msg-runtime-startup-complete:v1";
    private static final String STARTUP_MESSAGE_TYPE_VALUE = "{\"messageTypeFqn\":\"environment-manager:msg-runtime-"
            + "startup-complete:v1\",\"applicationName\":\"environment-manager\",\"messageTypeVersion\":1,\""
            + "objectTypeId\":\"5b88ac88-b8d7-4edb-a21a-18d35baa7ea4\",\"payloadSchemaName\":\"environment-manager:"
            + "runtimeDeploymentDefinition:v1.json\",\"defaultTopicFqn\":\"environment-manager:runtime-startup-complete"
            + "\",\"readAccess\":\"public\",\"writeAccess\":\"public\",\"isDeleted\":false}";

    // EM startup MPF data to initialize in Kafka
    private static final String STARTUP_TOPIC_NAME = "environment-manager.runtime-startup-complete";
    private static final int STARTUP_TOPIC_PARTITIONS = 2;
    private static final short STARTUP_TOPIC_REPLICATION_FACTOR = 2;

    // Default config values for retry.
    private static final int MAX_POLL_RETRIES = 20;
    private static final long DELAY_MS = 500;

    /**
     * Constructor of MPFMetadataInitializerImpl
     *
     * @param vertx         Vertx.
     * @param appName       Name of application initializing metadata.
     * @param moduleName    Name of module initializing metadata.
     * @param contextLogger Logger.
     */
    public MPFMetadataInitializer(Vertx vertx, String appName, String moduleName, ContextLogger contextLogger) {
        this.vertx = vertx;
        this.appName = appName;
        this.moduleName = moduleName;
        this.contextLogger = contextLogger;
    }

    /**
     * Create EM's startup MPF metadata in Redis and Kafka if it does not exist.
     * <p>
     * After creating the metadata, this method will synchronously poll to verify the Kafka startup topic was created.
     * This method will only try creating metadata if the module name is module-messaging-cluster-admin and the
     * application name is environment-manager. If either of these names changes for the respective module and app name
     * of MCA, this method must be changed to work properly. If it fails to create the metadata in either Redis or Kafka
     * this method will still try to create the other metadata if it does not exist.
     *
     * @return Completable.
     */
    public Completable createEMStartupMPFMetadataIfNotExists() {
        if (isModuleMCA()) {
            return createEMStartupRedisMetadata().onErrorResumeNext(err ->
                            Completable.fromAction(() -> contextLogger.error("Failed setting message type "
                                    + STARTUP_MESSAGE_TYPE_KEY + " in Redis", err)))
                    .andThen(Completable.defer(() -> createEMStartupKafkaTopic().onErrorResumeNext(err ->
                            Completable.fromAction(() -> contextLogger.error("Failed setting topic "
                                    + STARTUP_TOPIC_NAME + " in Kafka.", err)))));
        } else {
            return Completable.fromAction(() ->
                    contextLogger.debug("EM startup metadata initialization skipped because module"
                            + " is {} instead of {} or because app name is {} instead of "
                            + "{}.", moduleName, MODULE_MESSAGING_CLUSTER_ADMIN, appName, ENV_MANAGER_APP_NAME));
        }

    }

    /**
     * Return true if EM's MCA is the module calling this initialization.
     *
     * @return true if EM's MCA is the module calling this initialization.
     */
    private boolean isModuleMCA() {
        return appName.equalsIgnoreCase(ENV_MANAGER_APP_NAME)
                && moduleName.equalsIgnoreCase(MODULE_MESSAGING_CLUSTER_ADMIN);
    }

    /**
     * Create EM startup MPF metadata in Redis if it does not exist.
     *
     * @return Completable
     */
    private Completable createEMStartupRedisMetadata() {
        RedisClient redisClient = RedisClientHolder.getInstance(vertx);
        return redisClient.rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE, STARTUP_MESSAGE_TYPE_KEY,
                        STARTUP_MESSAGE_TYPE_VALUE)
                .ignoreElement()
                .doOnComplete(() -> contextLogger.debug(STARTUP_MESSAGE_TYPE_KEY + " exists in Redis."))
                .doOnError(err -> contextLogger.error("Failed to set " + STARTUP_MESSAGE_TYPE_KEY
                        + " in Redis.", err));
    }

    /**
     * Create EM's startup Kafka topic environment-manager.runtime-startup-complete if it does not exist.
     *
     * @return Completable once the topic is created and verified to exist in Kafka.
     */
    private Completable createEMStartupKafkaTopic() {
        TLNewTopic startupTopic = new TLNewTopic(STARTUP_TOPIC_NAME,
                STARTUP_TOPIC_PARTITIONS, STARTUP_TOPIC_REPLICATION_FACTOR);
        return getKafkaClient()
                .flatMapCompletable(kafkaClient -> createKafkaTopicIfNotExist(kafkaClient, startupTopic));
    }

    /**
     * Get a TLKafkaClient. Create and cache one if one has not been created yet.
     *
     * @return Single of a KafkaClient for interacting with Kafka.
     */
    private synchronized Single<TLKafkaClient> getKafkaClient() {
        if (Objects.isNull(kafkaClient)) {
            MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = MPFConfigRetrieverRegistry.getInstance();
            mpfConfigRetrieverRegistry.init(vertx);
            return mpfConfigRetrieverRegistry
                    .getTlMpfConfigRetriever()
                    .getKafkaBootstrapServerAddress()
                    .doOnError(err -> contextLogger.error("Fail to get bootstrap address", err))
                    .map(bootstrapServerAddress -> new TLKafkaClient(bootstrapServerAddress))
                    .doOnSuccess(client -> kafkaClient = client);
        } else {
            return Single.just(kafkaClient);
        }
    }

    /**
     * Create Kafka topic if it does not exist and poll to verify it is created.
     *
     * @param kafkaClient   Client for interacting with Kafka.
     * @param topic         Kafka topic to create.
     * @return Completable once topic is confirmed to exist in Kafka
     */
    private Completable createKafkaTopicIfNotExist(TLKafkaClient kafkaClient, TLNewTopic topic) {
        return kafkaClient.listAllTopicNames()
                .flatMapCompletable(existingTopics -> existingTopics.contains(STARTUP_TOPIC_NAME)
                        ? Completable.fromAction(() ->
                        contextLogger.debug(topic.getName() + " topic already exists in Kafka."))
                        : kafkaClient.createTopics(List.of(topic))
                        .andThen(pollForKafkaTopic(kafkaClient, topic.getName()))
                        .doOnComplete(() ->
                                contextLogger.info("Successfully created " + topic.getName() + " topic in Kafka"))
                        .onErrorResumeNext(err -> err instanceof TopicExistsException
                                ? Completable.fromAction(() ->
                                contextLogger.debug(topic.getName() + " topic already exists in Kafka."))
                                : Completable.error(err)));
    }

    /**
     * Poll for whether the given topicName exists in Kafka. Will retry 20 times over 10 seconds or until it does exist.
     *
     * @param kafkaClient Client for interacting with Kafka.
     * @param topicName Name of topic to look for in Kafka until it exists.
     * @return Completable once the topic is found in Kafka or the retry limit has been reached.
     */
    private Completable pollForKafkaTopic(TLKafkaClient kafkaClient, String topicName) {
        AtomicInteger retryCounter = new AtomicInteger(0);
        return Single.just(kafkaClient)
                .flatMap(TLKafkaClient::listAllTopicNames)
                .doOnSuccess(topics -> contextLogger.debug(() -> "Polling Kafka topics for " + topicName
                        + ". Attempt " + retryCounter.getAndIncrement() + "/" + MAX_POLL_RETRIES))
                .flatMapCompletable(existingTopics -> existingTopics.contains(topicName)
                        ? Completable.fromAction(() ->
                        contextLogger.info(topicName + " is confirmed to exist in Kafka."))
                        : Completable.error(new IllegalStateException(topicName + " does not exist in Kafka")))
                .retryWhen(ExponentialRetryRx.builder()
                        .withFixedDelay(DELAY_MS).withMaximumRetryCount(MAX_POLL_RETRIES).build());
    }
}