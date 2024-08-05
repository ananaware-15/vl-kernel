/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.config;

import com.google.common.cache.Cache;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroupRangeTypeDefinition;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MetricUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CALLING_APP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PRODUCER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SIZE_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;


/**
 * Class to retrieve MPF PartitionGroup metadata info from Redis
 * and store in a non-expiry cache.
 */
public class MPFPartitionGroupInfoRetriever implements TLCache {

    private static final String MESSAGE_TOPIC_CONFIG_TABLE = "MESSAGE_TOPICS_TABLE";

    private static ContextLogger contextLogger = DnpLoggerFactory.builder()
            .createLogger(MPFPartitionGroupInfoRetriever.class);
    private RedisClient redisClient;
    private Cache<String, Map<String, PartitionGroup>> partitionGroupCache;
    private static MPFPartitionGroupInfoRetriever INSTANCE = new MPFPartitionGroupInfoRetriever();
    private volatile boolean initialized = false;
    private MetricRegistry metricRegistry;

    public MPFPartitionGroupInfoRetriever() {
    }

    /**
     * Get config retriever instance.
     *
     * @return Global config retriever instance
     */
    public static MPFPartitionGroupInfoRetriever getInstance() {
        return INSTANCE;
    }

    /**
     * Initializes the config retriever instance
     *
     * @param vertx         Vertx object to init with
     */
    public synchronized void init(Vertx vertx) {
        if (!initialized) {
            this.redisClient = RedisClientHolder.getInstance(vertx);
            this.partitionGroupCache = getNoExpireCache();
            this.metricRegistry = new MetricRegistry();
            initialized = true;
        }
    }

    /**
     * Increments the producer counter metric for the given topic, partitionGroupName, and partition number.
     *
     * @param topic                 Topic the message will be published to
     * @param partitionGroupName    Partition Group the message will be published to
     * @param partitionNumber       Partition Number the message will be published to
     * @param callingAppName        Name of the app that publishing the message
     * @param messageSizeBucket     Message size bucket
     */
    public void incrementProducerPartitionCounter(String topic, String partitionGroupName, int partitionNumber,
                                                  String callingAppName, String messageSizeBucket) {
        metricRegistry.counter(MESSAGE_PRODUCER_PARTITION_COUNTER, List.of(Pair.of(MESSAGE_TOPIC_NAME_TAG, topic),
                        Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, partitionGroupName),
                        Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(partitionNumber)),
                        Pair.of(MESSAGE_CALLING_APP_NAME_TAG, callingAppName),
                        Pair.of(MESSAGE_SIZE_TAG, messageSizeBucket)))
                .increment();
    }

    /**
     * Fetches the message topic configuration based on the FQN.
     *
     * @param kafkaTopic kafka topic
     * @return single map of partitionGroupsNames to partitionGroups
     */
    public Single<Map<String, PartitionGroup>> getConfigForMessageTopic(String kafkaTopic) {
        String messageTopicFQN;
        if (StringUtils.isNotBlank(kafkaTopic)) {
            messageTopicFQN = TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN(kafkaTopic);
        } else {
            messageTopicFQN = kafkaTopic;
        }
        return getHashFromCacheEvent(MESSAGE_TOPIC_CONFIG_TABLE, messageTopicFQN)
                .doOnSuccess(groupMap -> contextLogger.debug(() -> getPartitionGroupLog(groupMap, messageTopicFQN)))
                .onErrorResumeNext(err -> {
                    String errMsg;
                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The config for Message Topic: %s doesn't exist.", messageTopicFQN);
                        throw new MPFBadRequestException(errMsg);
                    } else {
                        errMsg = String.format("Fail to get config for Message Topic: %s", messageTopicFQN);
                        throw new MPFInternalServerErrorException(errMsg);
                    }
                });
    }

    /**
     * Retrieves the cached data from instance cache. If not found, the data is retrieved from redis
     *
     * @param hashKey the Redis table name
     * @param topicFqn   message topic fqn
     * @return a Single map of partitionGroupsNames to partitionGroups
     */
    public Single<Map<String, PartitionGroup>> getHashFromCacheEvent(String hashKey, String topicFqn) {
        Map<String, PartitionGroup> val = partitionGroupCache.getIfPresent(topicFqn);
        if (val != null) {
            contextLogger.debug(() -> getCacheLog(true, hashKey, topicFqn));
            return Single.just(val);
        } else {
            contextLogger.debug(() -> getCacheLog(false, hashKey, topicFqn));
            return redisClient.rxGetHashFieldValue(hashKey, topicFqn)
                    .flatMap(str -> Json.decodeValue(str, ActionFetchMessageTopicMessageTopicTypeDef.class)
                            .toSingle()).map(topicTypeDef ->
                                verifyDefaultPartitionGroup(topicTypeDef, topicFqn));
        }
    }

    /**
     * Checks if Default Partition Group exists and adds to the group mapping if not.
     *
     * @param topicTypeDef  topic to check
     * @param topicFqn      topic Fqn to use
     * @return              Mapping of partitionGroup names to partitionGroups
     */
    private Map<String, PartitionGroup> verifyDefaultPartitionGroup(
            ActionFetchMessageTopicMessageTopicTypeDef topicTypeDef, String topicFqn) {
        int[] partitions = new int[topicTypeDef.getNumberPartitions()];
        Arrays.fill(partitions, -1);
        boolean defaultGroupExists = false;
        Map<String, PartitionGroup> groupMap = new HashMap<>();
        for (PartitionGroup partitionGroup : topicTypeDef.getPartitionGroups()) {
            if (partitionGroup.getName().equals(DEFAULT_PARTITION_GROUP)) {
                defaultGroupExists = true;
            }
            groupMap.put(partitionGroup.getName(), partitionGroup);
            for (PartitionGroupRangeTypeDefinition range : partitionGroup.getRanges()) {
                partitions[range.getStartIndex()] = range.getEndIndex();
            }
        }

        if (!defaultGroupExists) {
            PartitionGroup defaultPartitionGroup = new PartitionGroup()
                    .withName(DEFAULT_PARTITION_GROUP)
                    .withPartitionGroupType(PartitionGroup.PartitionGroupType.UNORDERED);

            List<PartitionGroupRangeTypeDefinition> defaultPartitionRanges = new ArrayList<>();
            PartitionGroupRangeTypeDefinition defaultRange = null;
            for (int i = 0; i < topicTypeDef.getNumberPartitions(); i++) {
                if (defaultRange != null && partitions[i] != -1) {
                    defaultPartitionRanges.add(new PartitionGroupRangeTypeDefinition()
                            .withStartIndex(defaultRange.getStartIndex())
                            .withEndIndex(i - 1));
                    defaultRange = null;
                    i = partitions[i];
                } else if (defaultRange == null && partitions[i] == -1) {
                    defaultRange = new PartitionGroupRangeTypeDefinition()
                            .withStartIndex(i);
                } else if (partitions[i] != -1) {
                    i = partitions[i];
                }
            }

            if (defaultRange != null) {
                defaultPartitionRanges.add(new PartitionGroupRangeTypeDefinition()
                        .withStartIndex(defaultRange.getStartIndex())
                        .withEndIndex(topicTypeDef.getNumberPartitions() - 1));
            }
            defaultPartitionGroup.setRanges(defaultPartitionRanges);
            groupMap.putIfAbsent(DEFAULT_PARTITION_GROUP, defaultPartitionGroup);

        }
        partitionGroupCache.put(topicFqn, groupMap);
        return groupMap;
    }

    /**
     * Gets partitionGroupInfo from the cache, error if not found.
     *
     * @param topicFqn  topic to find partitionGroups for
     * @return  map of partitionGroupsNames to partitionGroups
     */
    public Map<String, PartitionGroup> getPartitionGroupsFromCache(String topicFqn) {
        Map<String, PartitionGroup> val = partitionGroupCache.getIfPresent(topicFqn);
        if (val != null) {
            contextLogger.debug(() -> getCacheLog(true, MESSAGE_TOPIC_CONFIG_TABLE, topicFqn));
            return val;
        } else {
            throw new RuntimeException("Failed to retrieve partitionGroupInfo for topic "
                    + topicFqn + ". Cache failed to load.");
        }
    }

    protected String getPartitionGroupLog(Map<String, PartitionGroup> groupMap, String topicFqn) {
        String groupLog = String.format("\nPartition Groups for topic: %s\n", topicFqn);
        for (Map.Entry entry : groupMap.entrySet()) {
            PartitionGroup group = ((PartitionGroup) entry.getValue());
            groupLog += String.format("-Group Name: %s\n", group.getName());
            for (PartitionGroupRangeTypeDefinition range : group.getRanges()) {
                groupLog += String.format("--StartIndex: %s\n--EndIndex: %s\n",
                        range.getStartIndex(), range.getEndIndex());
            }
        }
        return groupLog;
    }

    private String getCacheLog(boolean isFound, String hashKey, String field) {
        return String.format("%s %s %s found in cache", hashKey, field, isFound ? "" : "NOT");
    }
}
