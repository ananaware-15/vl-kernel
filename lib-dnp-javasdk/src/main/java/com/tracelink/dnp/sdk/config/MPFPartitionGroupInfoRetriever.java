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
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;


/**
 * Class to retrieve MPF PartitionGroup metadata info from Redis
 * and store in a non-expiry cache.
 */
public class MPFPartitionGroupInfoRetriever implements TLCache {

    private static final String MESSAGE_TOPIC_CONFIG_TABLE = "MESSAGE_TOPICS_TABLE";

    private static ContextLogger contextLogger = DnpLoggerFactory.builder()
            .createLogger(MPFPartitionGroupInfoRetriever.class);
    private RedisClient redisClient;
    private Cache<String, List<PartitionGroup>> partitionGroupCacheCache;
    private static MPFPartitionGroupInfoRetriever INSTANCE = new MPFPartitionGroupInfoRetriever();
    private volatile boolean initialized = false;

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
     * @param vertx Vertx object to init with
     */
    public synchronized void init(Vertx vertx) {
        if (!initialized) {
            this.redisClient = RedisClientHolder.getInstance(vertx);
            this.partitionGroupCacheCache = getNoExpireCache();
            initialized = true;
        }
    }

    /**
     * Fetches the message topic configuration based on the FQN.
     *
     * @param messageTopicFQN message topic fqn
     * @return single of partition
     */
    public Single<List<PartitionGroup>> getConfigForMessageTopic(String messageTopicFQN) {
        return getHashFromCacheEvent(MESSAGE_TOPIC_CONFIG_TABLE, messageTopicFQN)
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
     * @param field   the field name
     * @return a Single
     */
    public Single<List<PartitionGroup>> getHashFromCacheEvent(String hashKey, String field) {
        List<PartitionGroup> val = partitionGroupCacheCache.getIfPresent(field);
        if (val != null) {
            contextLogger.debug(() -> getCacheLog(true, hashKey, field));
            return Single.just(val);
        } else {
            contextLogger.debug(() -> getCacheLog(false, hashKey, field));
            return redisClient.rxGetHashFieldValue(hashKey, field)
                    .flatMap(str -> Json.decodeValue(str, ActionFetchMessageTopicMessageTopicTypeDef.class)
                            .toSingle()).map(topicTypeDef -> {
                                partitionGroupCacheCache.put(field, topicTypeDef.getPartitionGroups());
                                return topicTypeDef.getPartitionGroups();
                            });
        }
    }

    /**
     * Gets partitionGroupInfo from the cache, error if not found.
     *
     * @param topicFqn  topic to find partitionGroups for
     * @return  list of partitionGroups associated to the topic
     * @throws MPFInternalServerErrorException if partitionGroups not found for topic
     */
    public List<PartitionGroup> getPartitionGroupsFromCache(String topicFqn) throws MPFInternalServerErrorException {
        List<PartitionGroup> val = partitionGroupCacheCache.getIfPresent(topicFqn);
        if (val != null) {
            contextLogger.debug(() -> getCacheLog(true, MESSAGE_TOPIC_CONFIG_TABLE, topicFqn));
            return val;
        } else {
            throw new MPFInternalServerErrorException("Failed to retrieve partitionGroupInfo for topic "
                    + topicFqn + ". Cache failed to load.");
        }
    }

    private String getCacheLog(boolean isFound, String hashKey, String field) {
        return String.format("%s %s %s found in cache", hashKey, field, isFound ? "" : "NOT");
    }
}
