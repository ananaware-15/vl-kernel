package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;

import java.util.concurrent.TimeUnit;

/**
 * A thread-safe, time-based cache using Guava that automatically evicts entries
 * after a specified duration.
 */
public class TimedCache {

    // Guava cache with 10-minute expiration policy after write
    private static final Cache<String, ReadResultEntry> CACHE = CacheBuilder.newBuilder()
            .expireAfterWrite(30, TimeUnit.SECONDS)
            .build();

    /**
     * Stores a key-value pair in the cache.
     *
     * @param key   The key
     * @param value The value
     */
    public static void put(String key, ReadResultEntry value) {
        CACHE.put(key, value);
    }

    /**
     * Retrieves the value associated with the given key.
     *
     * @param key The key
     * @return The cached value or null if not present
     */
    public static ReadResultEntry get(String key) {
        return CACHE.getIfPresent(key);
    }

    /**
     * Gets the cached value for the given key, or null if not present.
     *
     * @param key the key to look up
     * @return the cached value, or null if not present
     */
    public static ReadResultEntry getIfPresent(String key) {
        return CACHE.getIfPresent(key);
    }

    /**
     * Invalidates all entries in the cache.
     */
    public static void clear() {
        CACHE.invalidateAll();
    }

    /**
     * Removes a specific key from the cache.
     *
     * @param key The key to remove
     */
    public static void remove(String key) {
        CACHE.invalidate(key);
    }

    /**
     * Checks if the cache contains a given key.
     *
     * @param key The key to check
     * @return True if the key exists, false otherwise
     */
    public static boolean contains(String key) {
        return CACHE.getIfPresent(key) != null;
    }
}

