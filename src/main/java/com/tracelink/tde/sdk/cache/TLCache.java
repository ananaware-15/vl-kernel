package com.tracelink.tde.sdk.cache;

import com.google.common.base.Function;
import com.google.common.base.Supplier;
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

    default <K, V> LoadingCache<K, V> getNoexpireLoadingCache(Function<K, V> loadFunction) {
        return CacheBuilder.newBuilder()
                .build(CacheLoader.from(loadFunction));
    }
}
