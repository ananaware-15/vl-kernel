package com.tracelink.dnp.sdk.context.worldview.common;

import com.google.common.cache.Cache;
import com.tracelink.dnp.sdk.cache.TLCache;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Cache implementation to store bootstrap servers(kafka brokers) obtained from redis
 */
public class BootstrapServerCache implements TLCache {
    private Cache<String, String> cache;

    public BootstrapServerCache(int size, int time, TimeUnit timeUnit) {
        this.cache = getCache(size, time, timeUnit);
    }

    /**
     * Gets the cached value when present for bootstrapAddress.
     * @param key the key to fetch from cache
     * @return the fetched bootstrapAddress value if present
     */
    public String getBootstrapServerAddress(String key) {
        return cache.getIfPresent(key);
    }

    /**
     * Puts the bootstrapServerAddress into the cache.
     * @param key Key name
     * @param bootStrapServerAddress addresses to be cached
     */
    public void putBootstrapServerAddress(String key, String bootStrapServerAddress) {
        cache.put(key, bootStrapServerAddress);
    }

    /**
     * Removes a cached key and returns the evictedKeys.
     * @param cacheKey cachedKey that needs eviction
     * @return Returns evicted keys
     */
    private List<String> evict(String cacheKey) {
        Set<String> keys = cache.asMap().keySet();
        List<String> evictedKeys = new ArrayList<>();
        for (String key : keys) {
            if (key.equalsIgnoreCase(cacheKey)) {
                cache.invalidate(key);
                evictedKeys.add(key);
            }
        }
        return evictedKeys;
    }

}
