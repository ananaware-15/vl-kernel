package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.sdk.cache.SdkContextCache;

import java.util.Map;

public class ContextCacheImpl<K, V> implements ContextCache<K, V>, SdkContextCache<K, V> {

    private final Cache<K, V> cache;

    ContextCacheImpl(Cache<K, V> cache) {
        this.cache = cache;
    }

    @Override
    public V get(K key) {
        return cache.getIfPresent(key);
    }

    @Override
    public Map<K, V> get(Iterable<? extends K> keys) {
        return cache.getAllPresent(keys);
    }

    @Override
    public void put(K key, V value) {
        cache.put(key, value);
    }

    @Override
    public void put(Map<K, V> keyValueMap) {
        cache.putAll(keyValueMap);
    }

    @Override
    public void remove(K key) {
        cache.invalidate(key);
    }

    @Override
    public void remove(Iterable<? extends K> keys) {
        cache.invalidateAll(keys);
    }

    @Override
    public void clear() {
        cache.invalidateAll();
    }

    @Override
    public long size() {
        return cache.size();
    }
}
