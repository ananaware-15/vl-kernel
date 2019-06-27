package com.tracelink.tde.sdk.cache;

import com.google.common.base.Function;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;

import java.util.concurrent.TimeUnit;

public interface TLCache {

    default <K, V> LoadingCache<K, V> getLoadingCache(long size, long expireTime, TimeUnit expireTimeUnit, Function<K, V> loadFunction) {
        return CacheBuilder.newBuilder()
                .maximumSize(size)
                .expireAfterWrite(expireTime, expireTimeUnit)
                .build(CacheLoader.from(loadFunction));
    }

    default <K, V> LoadingCache<K, V> getNoExpireLoadingCache(Function<K, V> loadFunction) {
        return CacheBuilder.newBuilder()
                .build(CacheLoader.from(loadFunction));
    }

    default <K, V> Cache<K, V> getCache(long size, long expireTime, TimeUnit expireTimeUnit) {
        return CacheBuilder.newBuilder()
                .maximumSize(size)
                .expireAfterWrite(expireTime, expireTimeUnit)
                .build();
    }

    default <K, V> Cache<K, V> getNoExpireCache() {
        return CacheBuilder.newBuilder()
                .build();
    }
}
