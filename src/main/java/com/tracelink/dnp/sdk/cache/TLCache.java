package com.tracelink.dnp.sdk.cache;

import com.google.common.base.Function;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;

import java.util.concurrent.TimeUnit;

/**
 * A initial interface that can be used to create guava cache, users can overwrite if they want to create their own
 */
public interface TLCache {

    /**
     * A default implementation to get a loading cache(entries might need to invalidate)
     * @param size              - loading cache size
     * @param expireTime        - expire time
     * @param expireTimeUnit    - expire time unit
     * @param loadFunction      - the load function if no entry in the cache
     * @param <K>               - cache entry key
     * @param <V>               - cache entry value
     * @return                  - a loading cache
     */
    default <K, V> LoadingCache<K, V> getLoadingCache(long size, long expireTime,
                                                      TimeUnit expireTimeUnit, Function<K, V> loadFunction) {
        return CacheBuilder.newBuilder()
                .maximumSize(size)
                .expireAfterWrite(expireTime, expireTimeUnit)
                .build(CacheLoader.from(loadFunction));
    }

    /**
     * A default implementation to get a loading cache that don't want to invalidate its cache entries
     * @param loadFunction      - the load function if no entry in the cache
     * @param <K>               - cache entry key
     * @param <V>               - cache entry value
     * @return                  - a loading cache
     */
    default <K, V> LoadingCache<K, V> getNoExpireLoadingCache(Function<K, V> loadFunction) {
        return CacheBuilder.newBuilder()
                .build(CacheLoader.from(loadFunction));
    }

    /**
     * A default implementation to get a general cache(entries might need to invalidate)
     * @param size              - cache size
     * @param expireTime        - expire time
     * @param expireTimeUnit    - expire time unit
     * @param <K>               - cache entry key
     * @param <V>               - cache entry value
     * @return                  - a general cache
     */
    default <K, V> Cache<K, V> getCache(long size, long expireTime, TimeUnit expireTimeUnit) {
        return CacheBuilder.newBuilder()
                .maximumSize(size)
                .expireAfterWrite(expireTime, expireTimeUnit)
                .build();
    }

    /**
     * A default implementation to get a general cache that don't want to invalidate its cache entries
     * @param <K>               - cache entry key
     * @param <V>               - cache entry value
     * @return                  - a general cache
     */
    default <K, V> Cache<K, V> getNoExpireCache() {
        return CacheBuilder.newBuilder()
                .build();
    }

    /**
     * A default implementation to get a general cache that don't want to invalidate its cache entries
     * @param <K>               - cache entry key
     * @param <V>               - cache entry value
     * @return                  - a general cache
     */
    default <K, V> Cache<K, V> getNoExpireCacheWithStats() {
        return CacheBuilder.newBuilder().recordStats()
                .build();
    }
}
