package com.tracelink.dnp.sdk.context.worldview.utils;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.utils.ReactiveTypeFlag;
import software.amazon.awssdk.regions.Region;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class AWSClientsCache implements TLCache {

    private Cache<String, AwsClient> cache;
    private List<Class<?>> supportedClients;

    /**
     * Constructor
     *
     * @param size             Cache size
     * @param time             Time to live (#of units)
     * @param timeUnit         Time to live unit
     * @param supportedClients List of supported clients
     */
    public AWSClientsCache(int size, int time, TimeUnit timeUnit, List<Class<?>> supportedClients) {
        this.cache = getCache(size, time, timeUnit);
        this.supportedClients = supportedClients;
    }

    /**
     * Get client from cache
     *
     * @param key Client key
     * @return Client instance
     */
    public AwsClient getClient(String key) {
        return cache.getIfPresent(key);
    }

    /**
     * Get all clients from cache
     *
     * @return Map<String, AwsClient>
     */
    public Map<String, AwsClient> getAllClients() {
        return cache.asMap();
    }

    /**
     * Put client to cache
     *
     * @param key       Client key
     * @param awsClient Client instance
     */
    public void putClient(String key, AwsClient awsClient) {
        boolean isSupported = supportedClients.stream().anyMatch(cls -> cls.isInstance(awsClient));
        if (isSupported) {
            cache.put(key, awsClient);
        } else {
            throw new IllegalArgumentException(String.format("Only clients of type = %s are allowed", supportedClients));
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


