/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.startup.mpf;

import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.kafka.client.admin.TLKafkaClient;
import com.tracelink.kafka.client.admin.TLNewTopic;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.kafka.common.errors.TopicExistsException;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TOPICS_TABLE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;

/**
 * Class to initialize EM MPF metadata needed for startup.
 *
 * Created 13JAN2022
 * @author jpowell
 */
public class EmMpfMetadataInitializer {
    private final Vertx vertx;
    private final String appName;
    private final String moduleName;
    private final ContextLogger contextLogger;
    private static TLKafkaClient kafkaClient;

    static final String MODULE_MESSAGING_CLUSTER_ADMIN = "module-messaging-cluster-admin";
    static final String KAFKA_STARTUP_TOPIC_NAME = "environment-manager.runtime-startup-complete";
    static final String REDIS_STARTUP_TOPIC_NAME = KAFKA_STARTUP_TOPIC_NAME.replace(".", ":");

    // EM startup MPF data to initialize in Redis
    static final String STARTUP_MESSAGE_2_TYPE_KEY = "environment-manager:msg-runtime-startup-complete:v3";
    static final String STARTUP_MESSAGE_2_TYPE_VALUE = new JsonObject()
            .put("messageTypeFqn", "environment-manager:msg-runtime-startup-complete:v3")
            .put("applicationName", "environment-manager")
            .put("messageTypeVersion", 3)
            .put("objectTypeId", "5b88ac88-b8d7-4edb-a21a-18d35baa7ea4")
            .put("payloadSchemaName", "environment-manager:runtimeDeploymentDefinition:v2.json")
            .put("defaultTopicFqn", REDIS_STARTUP_TOPIC_NAME)
            .put("messageClass", "FACT")
            .put("readAccess", "public")
            .put("writeAccess", "public")
            .put("isDeleted", false).toString();

    static final String APP_MESSAGE_INFO_TABLE = "APP_MESSAGE_INFO_TABLE";
    static final String EM_APP_MESSAGE_INFO_KEY = "environment-manager";
    static final String EM_APP_MESSAGE_INFO_VALUE = new JsonObject()
            .put("applicationName", "environment-manager")
            .put("messagePipelineList", new JsonArray(List.of(
                    new JsonObject()
                            .put("messagePipelineName", "environment-manager:environment-manager-messagePipeline")
                            .put("topicsToPoll", new JsonArray(List.of(
                                    REDIS_STARTUP_TOPIC_NAME,
                                    "environment-manager:rebuildTopic",
                                    "environment-manager:ccm-default-messageTopic",
                                    "environment-manager:updated-deploymentInformation"
                            )))
                            .put("numberOfConsumers", 1)
                            .put("consumerPollIntervalMs", 5000)
                            .put("consumerMaxPollRecords", 10)
                            .put("maxMessageProcessingTimeInMins", 2)
                            .put("isDeleted", false)
            )))
            .put("deadLetterQueue", "environment-manager:dlq-topic")
            .put("provider", "tracelink")
            .put("applicationType", "System").toString();

    // EM startup MPF data to initialize in Kafka and Redis
    private static final int STARTUP_TOPIC_PARTITIONS = 2;
    private static final short STARTUP_TOPIC_REPLICATION_FACTOR = 2;
    private static final int STARTUP_TOPIC_RETENTION_SECONDS = 604800;
    private static final int STARTUP_TOPIC_RETENTION_BYTES = 16;
    private static final String AWS_MSK_CLUSTER_NAME = com.tracelink.dnp.sdk.utils.EnvironmentUtils.getCluster()
            + "-" + EnvironmentUtils.getNamespace() + "-kafka-cluster";
    static final String STARTUP_TOPIC_VALUE = new JsonObject()
            .put("replicationFactor", STARTUP_TOPIC_REPLICATION_FACTOR)
            .put("partitionGroups", new JsonArray()
                    .add(new JsonObject()
                            .put("ranges", new JsonArray()
                                    .add(new JsonObject()
                                            .put("startIndex", 0)
                                            .put("endIndex", STARTUP_TOPIC_PARTITIONS - 1)))
                            .put("partitionGroupType", "UNORDERED")
                            .put("name", "DEFAULT_PARTITION_GROUP")))
            .put("numberPartitions", STARTUP_TOPIC_PARTITIONS)
            .put("compressionType", "gzip")
            .put("retentionInSeconds", STARTUP_TOPIC_RETENTION_SECONDS)
            .put("messageTopicType", "normal")
            .put("messageTopicFqn", REDIS_STARTUP_TOPIC_NAME)
            .put("awsClusterName", AWS_MSK_CLUSTER_NAME)
            .put("retentionBytes", STARTUP_TOPIC_RETENTION_BYTES)
            .put("partitionPolicy", "random")
            .put("isDeleted", false)
            .put("environmentName", EnvironmentUtils.getNamespace())
            .put("readAccess", "public")
            .put("writeAccess", "public")
            .put("applicationName", "environment-manager")
            .put("cleanupPolicy", "compact")
            .toString();

    // Default config values for retry.
    private static final int MAX_POLL_RETRIES = 20;
    private static final long DELAY_MS = 500;

    /**
     * Constructor of EmMpfMetadataInitializer
     *
     * @param vertx         Vertx.
     * @param appName       Name of application initializing metadata.
     * @param moduleName    Name of module initializing metadata.
     * @param contextLogger Logger.
     */
    public EmMpfMetadataInitializer(Vertx vertx, String appName, String moduleName, ContextLogger contextLogger) {
        this.vertx = vertx;
        this.appName = appName;
        this.moduleName = moduleName;
        this.contextLogger = contextLogger;
    }

    /**
     * Create EM's startup MPF metadata in Redis and Kafka if it does not exist.
     * <p>
     * After creating the metadata, this method will poll to verify the Kafka startup topic was created.
     * This method will only try creating metadata if the module name is module-messaging-cluster-admin and the
     * application name is environment-manager. If either of these names changes for the respective module and app name
     * of MCA, this method must be changed to work properly. If it fails to create the metadata in either Redis or Kafka
     * this method will still try to create the other metadata if it does not exist.
     *
     * @return Completable.
     */
    public Completable createEMStartupMPFMetadataIfNotExists() {
        if (isModuleMCA()) {
            contextLogger.info("Starting MPF metadata creation if needed");
            return createEMStartupRedisMetadata()
                    .andThen(createEMAppMessageInfoRedisMetadata())
                    .andThen(createEMStartupTopicRedisMetadata())
                    .andThen(Completable.defer(() -> createEMStartupKafkaTopic().onErrorResumeNext(err ->
                            Completable.fromAction(() -> contextLogger.error("Failed setting topic "
                                    + KAFKA_STARTUP_TOPIC_NAME + " in Kafka.", err)))));
        } else {
            return Completable.complete();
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
     * Create the MPF metadata in Redis if it does not exist.
     * @param redisTable - The redis table.
     * @param redisKey - The redis key.
     * @param redisValue - The redis value.
     * @return Completable
     */
    private Completable createRedisMetadata(String redisTable, String redisKey, String redisValue) {
        RedisClient redisClient = RedisClientHolder.getInstance(vertx);
        return redisClient.rxSetHashWithKeyValueIfNotExist(redisTable, redisKey,
                        redisValue)
                .ignoreElement()
                .doOnComplete(() -> contextLogger.debug("Table: [" + redisTable + "] Key: [" + redisKey
                        + "] exists in Redis."))
                // Skip if redis returns error
                .onErrorResumeNext(err ->
                        Completable.fromAction(() -> contextLogger.error("Failed setting Table: [" + redisTable
                                + "] Key: [" + redisKey + "] in Redis.", err)));
    }

    /**
     * Create the EM Application Message Info in Redis if it does not exist.
     * @return Completable
     */
    private Completable createEMAppMessageInfoRedisMetadata() {
        return createRedisMetadata(APP_MESSAGE_INFO_TABLE, EM_APP_MESSAGE_INFO_KEY,
                EM_APP_MESSAGE_INFO_VALUE);
    }

    private Completable createEMStartupTopicRedisMetadata() {
        contextLogger.info("Creating startup topic if needed");
        return createRedisMetadata(MESSAGE_TOPICS_TABLE, REDIS_STARTUP_TOPIC_NAME, STARTUP_TOPIC_VALUE)
                .doOnComplete(() -> contextLogger.info("Successfully created startup topic or it already exists"));
    }

    /**
     * Create EM startup MPF metadata in Redis if it does not exist.
     *
     * @return Completable
     */
    private Completable createEMStartupRedisMetadata() {
        return createRedisMetadata(
                        MESSAGE_TYPE_CONFIG_TABLE,
                        STARTUP_MESSAGE_2_TYPE_KEY,
                        STARTUP_MESSAGE_2_TYPE_VALUE);
    }

    /**
     * Create EM's startup Kafka topic environment-manager.runtime-startup-complete if it does not exist.
     *
     * @return Completable once the topic is created and verified to exist in Kafka.
     */
    private Completable createEMStartupKafkaTopic() {
        TLNewTopic startupTopic = new TLNewTopic(KAFKA_STARTUP_TOPIC_NAME,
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
            MPFRedisClient.getInstance().init(vertx, contextLogger);
            MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
            mpfConfigRetriever.init(vertx);
            return mpfConfigRetriever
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
                .flatMapCompletable(existingTopics -> existingTopics.contains(topic.getName())
                        ? Completable.fromAction(() ->
                        contextLogger.debug(topic.getName() + " topic already exists in Kafka."))
                        : kafkaClient.createTopics(List.of(topic))
                        .andThen(pollForKafkaTopic(kafkaClient, topic.getName()))
                        .doOnComplete(() ->
                                contextLogger.info("Successfully created " + topic.getName() + " topic in Kafka"))
                        .onErrorResumeNext(err -> err instanceof TopicExistsException
                                ? Completable.fromAction(() ->
                                contextLogger.debug(topic.getName() + " topic already exists in Kafka."))
                                : Completable.error(err)))
                .onErrorResumeNext(err ->
                        Completable.fromAction(() -> contextLogger.error("Failed setting topic "
                                + topic.getName() + " in Kafka.", err)));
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