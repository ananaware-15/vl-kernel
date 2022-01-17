/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.startup.mpf;

import com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.kafka.client.admin.TLKafkaClient;
import com.tracelink.kafka.client.admin.TLNewTopic;
import io.reactivex.Completable;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Objects;

/**
 * Class to initialize MPF metadata needed for startup.
 *
 * Created 13JAN2022
 * @author jpowell
 */
public class MPFMetadataInitializerImpl implements MPFMetadataInitializer {
    private final Vertx vertx;
    private final String appName;
    private final String moduleName;
    private final ContextLogger contextLogger;
    private static TLKafkaClient kafkaClient;

    // Default config values for retry.
    private static final int POLL_RETRIES = 20;
    private static final long DELAY_MS = 500;

    /**
     * Constructor of MPFMetadataInitializerImpl
     *
     * @param vertx         Vertx.
     * @param appName       Name of application initializing metadata.
     * @param moduleName    Name of module initializing metadata.
     * @param contextLogger Logger.
     */
    MPFMetadataInitializerImpl(Vertx vertx, String appName, String moduleName, ContextLogger contextLogger) {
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
     * of MCA, this method must be changed to work properly.
     *
     * @return Completable.
     */
    @Override
    public Completable createEMStartupMPFMetadataIfNotExists() {
        return isModuleMCA()
                ? createEMStartupRedisMetadata()
                .andThen(createEMStartupKafkaTopic())
                .doOnComplete(() -> contextLogger.info("EM startup MPF metadata exists in Kafka and Redis."))
                .doOnError(err -> contextLogger.error("Failed to create EM startup MPF metadata.", err))
                : Completable.complete()
                .doOnComplete(() -> contextLogger.debug("EM startup metadata initialization skipped because module"
                        + " is {} instead of module-messaging-cluster-admin or because app name is {} instead of "
                        + "environment-manager.", moduleName, appName));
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
                .doOnComplete(() -> contextLogger.debug("EM startup MPF metadata exists in Redis."))
                .doOnError(err -> contextLogger.error("Failed to set EM startup MPF metadata in Redis.", err));
    }

    /**
     * Create EM's startup Kafka topic environment-manager.runtime-startup-complete if it does not exist.
     *
     * @return Completable once the topic is created and verified to exist in Kafka.
     */
    private Completable createEMStartupKafkaTopic() {
        TLNewTopic startupTopic = new TLNewTopic(STARTUP_TOPIC_NAME,
                STARTUP_TOPIC_PARTITIONS, STARTUP_TOPIC_REPLICATION_FACTOR);
        return Objects.nonNull(kafkaClient)
                ? createKafkaTopicIfNotExist(kafkaClient, startupTopic)
                : MPFConfigRetrieverRegistry.getInstance()
                .getTlMpfConfigRetriever()
                .getKafkaBootstrapServerAddress()
                .doOnError(err -> contextLogger.error("Fail to get bootstrap address", err))
                .flatMapCompletable(bootstrapServerAddress -> {
                    kafkaClient = new TLKafkaClient(bootstrapServerAddress);
                    return createKafkaTopicIfNotExist(kafkaClient, startupTopic);
                });
    }

    /**
     * Create Kafka topic if it does not exist and poll to verify it is created.
     *
     * @param kafkaClient   KafkaClient
     * @param topic         Kafka topic to create.
     * @return Completable once topic is confirmed to exist in Kafka
     */
    private Completable createKafkaTopicIfNotExist(TLKafkaClient kafkaClient, TLNewTopic topic) {
        return kafkaClient.listAllTopicNames()
                .flatMapCompletable(existingTopics -> existingTopics.contains(STARTUP_TOPIC_NAME)
                        ? Completable.complete()
                        .doOnComplete(() -> contextLogger.debug(topic.getName() + " topic already exists in Kafka."))
                        : kafkaClient.createTopics(List.of(topic))
                        .andThen(pollForKafkaTopic(kafkaClient, topic.getName()))
                        .doOnComplete(() ->
                                contextLogger.info("Successfully created " + topic.getName() + " topic in Kafka"))
                        .doOnError(err -> contextLogger.error("Failed to create " + topic.getName() + " topic in Kafka.",
                                err)));
    }

    /**
     * Poll for whether the given topicName exists in Kafka. Will retry until it does exist.
     *
     * @param kafkaClient KafkaClient.
     * @param topicName Name of topic to look for in Kafka until it exists.
     * @return Completable once the topic is found in Kafka.
     */
    private Completable pollForKafkaTopic(TLKafkaClient kafkaClient, String topicName) {
        return kafkaClient.listAllTopicNames().flatMapCompletable(existingTopics -> existingTopics.contains(topicName)
                        ? Completable.complete()
                        .doOnComplete(() -> contextLogger.info(topicName + " is confirmed to exists in Kafka."))
                        : Completable.error(new Exception(topicName + " does not exist in Kafka")))
                .retryWhen(ExponentialRetryRx.builder()
                        .withFixedDelay(DELAY_MS).withMaximumRetryCount(POLL_RETRIES).build());
    }

    /**
     * Return true if EM's MCA is the module calling this initialization.
     *
     * @return true if EM's MCA is the module calling this initialization.
     */
    private boolean isModuleMCA() {
        return appName.equalsIgnoreCase(ENVIRONMENT_MANAGER)
                && moduleName.equalsIgnoreCase(MODULE_MESSAGING_CLUSTER_ADMIN);
    }

}
