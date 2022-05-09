/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.redis;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;

/**
 * Wrapper class for redis client, it takes care all common logic
 */
@SuppressWarnings("unused")
public class RedisClient {
    private final TLRedisClientConfig redisClientConfig;
    private volatile boolean initialized = false;
    private TLRedisClient redisClient;
    private static ContextLogger contextLogger = DnpLoggerFactory.builder().createLogger(MPFConfigRetriever.class);

    /**
     * The constructor of RedisWrapper.
     *
     * @param redisServerAddr - redis server addresss
     * @param redisServerPort - redis server port
     * @param vertx           - vertx
     */
    RedisClient(String redisServerAddr, int redisServerPort, Vertx vertx) {
        this.redisClientConfig = new TLRedisClientConfig()
                .withVertx(vertx)
                .withHost(redisServerAddr)
                .withPort(redisServerPort);
    }

    /**
     * The method to initialize the RedisWrapper
     *
     * @return A single of TLRedisClient
     */
    public Single<TLRedisClient> init() {
        if (initialized) {
            return Single.just(redisClient);
        } else {
            return buildRedisClient().doOnSuccess(client -> {
                redisClient = client;
                initialized = true;
            });
        }
    }

    private Single<TLRedisClient> buildRedisClient() {
        return TLRedisClientRegistry.getProvider().getClient(redisClientConfig);
    }

    /**
     * Returns the value associated with field in the hash stored at key.
     *
     * @param hashKey the hash key
     * @param field   the key of the hash
     * @return the value associated with field
     */
    public Single<String> rxGetHashFieldValue(String hashKey, String field) {
        //The following statement will be removed in the actual code
        contextLogger.info("Retrieving the App config for the following app : " + field);
        return init()
                .flatMap(client -> client.rxGetHashFieldValue(hashKey, field));
    }

    /**
     * Returns the value associated with fields in the hash stored at key.
     *
     * @param hashKey the hash key
     * @param fields  the keys of the hash
     * @return the values associated with fields
     */
    public Single<Map<String, String>> rxGetMultiHashFieldValue(String hashKey, List<String> fields) {
        return init()
                .flatMap(client -> client.rxGetMultiHashFieldValue(hashKey, fields));
    }

    /**
     * Set key to hold the string value. If key already holds a value,
     * it is overwritten, regardless of its type.
     *
     * @param key   the key against which the value has to be set
     * @param value the value to be set against the key
     * @return OK if successful
     */
    public Single<String> rxSetKey(String key, String value) {
        return init()
                .flatMap(client -> client.rxSetKey(key, value));
    }

    /**
     * Get the value of key. If the key does not exist the special value 'nil' is returned.
     *
     * @param key key to fetch from redis
     * @return String value stored at the key else return 'nil'
     */
    public Single<String> rxGetKey(String key) {
        return init()
                .flatMap(client -> client.rxGetKey(key));
    }

    /**
     * Set key to hold string value if key does not exist.
     * When key already holds a value, no operation is performed.
     *
     * @param key   key to be stored
     * @param value value to be stored at the key
     * @return 1 if key is set, 0 otherwise
     */
    public Single<String> rxSetKeyIfNotExist(String key, String value) {
        return init()
                .flatMap(client -> client.rxSetKeyIfNotExist(key, value));
    }

    /**
     * Removes the specified keys. A key is ignored if it does not exist.
     *
     * @param key input the key to delete
     * @return integer representing number of keys deleted
     */
    public Single<String> rxDeleteKey(String key) {
        return init()
                .flatMap(client -> client.rxDeleteKey(key));
    }

    /**
     * Sets field in the hash stored at key to value.
     * If key does not exist, a new key holding a hash is created.
     * If field already exists in the hash, it is overwritten.
     *
     * @param hkey  key of the hash to be created/or hash in which key has to be added
     * @param fkey  sub-key or the field key to be stored inside the hash
     * @param value value to be stored at sub-key/field key
     * @return 1 if field is a new field in the hash, 0 if field already exists in the hash
     */
    public Single<String> rxSetHashWithKeyValue(String hkey, String fkey, String value) {
        return init()
                .flatMap(client -> client.rxSetHashWithKeyValue(hkey, fkey, value));
    }

    /**
     * Sets field in the hash stored at key to value if none exists.
     * If key does not exist, a new key holding a hash is created.
     * If field already exists in the hash, it is overwritten.
     *
     * @param hkey  key of the hash to be created/or hash in which key has to be added
     * @param fkey  sub-key or the field key to be stored inside the hash
     * @param value value to be stored at sub-key/field key
     * @return boolean value of operation
     */
    public Single<String> rxSetHashWithKeyValueIfNotExist(String hkey, String fkey, String value) {
        return init()
                .flatMap(client -> client.rxSetHashWithKeyValueIfNotExist(hkey, fkey, value));
    }

    /**
     * Sets the given keys to their respective values.
     * This replaces existing values with new values, just as regular setKey command.
     *
     * @param args list containing keys values
     * @return string reply OK.
     */
    public Single<String> rxSetMultipleKeys(List<String> args) {
        return init()
                .flatMap(client -> client.rxSetMultipleKeys(args));
    }

    /**
     * If key already exists and is a string, this command appends the value at the end of the string.
     * If key does not exist it is created and set as an empty string
     *
     * @param key   the key, the value of which has to be appended
     * @param value the value that is appended
     * @return the length of the string after the append operation
     */
    public Single<String> rxAppendValue(String key, String value) {
        return init()
                .flatMap(client -> client.rxAppendValue(key, value));
    }

    /**
     * Sets the specified fields to their respective values in the hash stored at key.
     * This command overwrites any specified fields already existing in the hash.
     * If key does not exist, a new key holding a hash is created.
     *
     * @param key the key of the hash set
     * @param map the map of values
     * @return OK if successful
     */
    public Single<String> rxSetMultipleHashFields(String key, Map<String, String> map) {
        return init()
                .flatMap(client -> client.rxSetMultipleHashFields(key, map));
    }


    /**
     * Returns the values of all specified keys. For every key that does not hold a string value or does not exist,
     * the special value nil is returned. Because of this, the operation never fails.
     *
     * @param keyList list of keys
     * @return list of values at the specified keys
     */
    public Single<List<String>> rxGetMultipleKeyValues(List<String> keyList) {
        return init()
                .flatMap(client -> client.rxGetMultipleKeyValues(keyList));
    }

    /**
     * Returns all fields and values of the hash stored at key. In the returned value, every field name is followed by
     * its value.
     *
     * @param hashKey the hash key
     * @return all fields and values of the hash stored at key, or an empty list when key does not exist
     */
    public Single<List<String>> rxHashGetAllKeyValues(String hashKey) {
        return init()
                .flatMap(client -> client.rxHashGetAllKeyValues(hashKey));
    }

    /**
     * Returns all key names in the hash stored at key.
     *
     * @param hashKey the hash key
     * @return list of keys in the hash, or an empty list when key does not exist
     */
    public Single<List<String>> rxHashGetAllKeys(String hashKey) {
        return init()
                .flatMap(client -> client.rxHashGetAllKeys(hashKey));
    }

    /**
     * Increments the number stored at key by one. If the key does not exist,
     * it is set to 0 before performing the operation.
     *
     * @param key the key
     * @return value of key after the increment
     */
    public Single<String> rxIncrementKey(String key) {
        return init()
                .flatMap(client -> client.rxIncrementKey(key));
    }

    /**
     * Removes the specified fields from the hash stored at key. Specified fields that do not exist
     * within this hash are ignored. If key does not exist, it is treated as an empty hash and this command returns 0.
     *
     * @param hashKey hash from which the field/sub-key has to be dropped
     * @param subkey  key to be dropped
     * @return returns integer specifying number of fields deleted
     */
    public Single<String> rxDeleteKeyInHash(String hashKey, String subkey) {
        return init()
                .flatMap(client -> client.rxDeleteKeyInHash(hashKey, subkey));
    }

    /**
     * Deletes everything in the current DB, never fails.
     *
     * @return Ok on success.
     */
    public Single<String> rxFlushDb() {
        return init()
                .flatMap(TLRedisClient::rxFlushDb);
    }

    /**
     * @param hashKey key of the hash from which multiple fields/keys has to be deleted.
     * @param args    list of keys that are to be deleted.
     * @return Integer specifying the number of keys deleted.
     */
    public Single<String> rxDeleteMultipleHashFields(String hashKey, List<String> args) {
        return init()
                .flatMap(client -> client.rxDeleteMultipleHashFields(hashKey, args));
    }

    /**
     * @param key check if a given key exists
     * @return 1 if it exists else 0
     */
    public Single<Long> rxKeyExists(String key) {
        return init()
                .flatMap(client -> client.rxKeyExists(key));
    }

    /**
     * @param key     key for which expire time has to be set
     * @param seconds time in seconds to set for ttl
     * @return 1 is time is set, 0 if key does not exist
     */
    public Single<Boolean> rxExpireKey(String key, long seconds) {
        return init()
                .flatMap(client -> client.rxExpireKey(key, seconds));
    }

    /**
     * @param key   key to be set
     * @param secs  time in seconds to be set for expiration
     * @param value the value to be set for the key
     * @return OK for success
     */
    public Single<String> setKeyWithExpiry(String key, long secs, String value) {
        return init()
                .flatMap(client -> client.setKeyWithExpiry(key, secs, value));
    }

    /**
     * @param key      hash key
     * @param fieldKey field key in hash
     * @return 1 if exist 0 if doesn't
     */
    public Single<Long> rxKeyExistInHash(String key, String fieldKey) {
        return init()
                .flatMap(client -> client.rxKeyExistInHash(key, fieldKey));
    }
}
