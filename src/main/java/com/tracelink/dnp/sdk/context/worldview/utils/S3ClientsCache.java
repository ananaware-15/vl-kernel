package com.tracelink.dnp.sdk.context.worldview.utils;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.utils.ReactiveTypeFlag;
import software.amazon.awssdk.regions.Region;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class S3ClientsCache implements TLCache {

    private static S3ClientsCache instance;

    private Cache<String, AwsClient> cache = getCache(1000, 60, TimeUnit.MINUTES);

    private S3ClientsCache() {
    }

    public static S3ClientsCache getInstance() {
        if (instance == null) {
            instance = new S3ClientsCache();
        }
        return instance;
    }

    /**
     * Get client from cache
     *
     * @param key client key
     * @return AwsClient instance
     */
    public AwsClient getClient(String key) {
        return cache.getIfPresent(key);
    }

    /**
     * Get all clients in cache
     *
     * @return Map<String, AwsClient>
     */
    public Map<String, AwsClient> getAllClients() {
        return cache.asMap();
    }

    /**
     * Put client to cache
     *
     * @param type      NON_RX or RX
     * @param key       Client key
     * @param awsClient Client instance
     */
    public void putClient(ReactiveTypeFlag type, String key, AwsClient awsClient) {
        if (type == ReactiveTypeFlag.NON_RX) {
            cache.put(key, AwsClient.getTypeSafeClient(awsClient, String.valueOf(S3Client.class.getName())));
        } else if (type == ReactiveTypeFlag.RX) {
            cache.put(key, AwsClient.getTypeSafeClient(awsClient, String.valueOf(S3ClientRx.class.getName())));
        } else {
            throw new IllegalArgumentException(String.format("Invalid reactive type, expecting either %s or %s", ReactiveTypeFlag.NON_RX, ReactiveTypeFlag.RX));
        }
    }

    /**
     * Evict client by region
     *
     * @param region region
     */
    public List<String> evictClientByRegion(Region region) {
        return evict(String.valueOf(region), 0);
    }

    /**
     * Evict client by Dataspace name
     *
     * @param dataspaceName dataspaceName
     * @return evictedKeys
     */
    public List<String> evictClientByDataspace(String dataspaceName) {
        return evict(dataspaceName, 1);
    }

    /**
     * Evict client by Type
     *
     * @param type type
     * @return evictedKeys
     */
    public List<String> evictClientByReactiveType(ReactiveTypeFlag type) {
        return evict(String.valueOf(type), 2);
    }

    /**
     * Util function to evict a client
     *
     * @param cacheKey cacheKey used to store the client
     * @param index    index to match in cacheKey (Region -> 0, AppName -> 1, Type -> 2)
     * @return evictedKeys
     */
    private List<String> evict(String cacheKey, int index) {
        Set<String> keys = cache.asMap().keySet();
        List<String> evictedKeys = new ArrayList<>();
        for (String key : keys) {
            if (key.split("::")[index].equalsIgnoreCase(cacheKey)) {
                cache.invalidate(key);
                evictedKeys.add(key);
            }
        }
        return evictedKeys;
    }
}


