package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.cache.ContextCache;
import org.graalvm.polyglot.HostAccess;
import software.amazon.awssdk.services.s3.model.S3Request;

import java.util.Map;

public class ContextCacheImpl<K, V> implements ContextCache<K, V> {

    private final Cache<K, V> cache;

    ContextCacheImpl(Cache<K, V> cache) {
        this.cache = cache;
    }

    @Override
    @HostAccess.Export
    public V get(K key) {
        return cache.getIfPresent(key);
    }

    @Override
    @HostAccess.Export
    public Map<K, V> get(Iterable<? extends K> keys) {
        return cache.getAllPresent(keys);
    }

    @Override
    @HostAccess.Export
    public void put(K key, V value) {
        cache.put(key, value);
    }

    @Override
    @HostAccess.Export
    public void put(Map<K, V> keyValueMap) {
        cache.putAll(keyValueMap);
    }

    @Override
    @HostAccess.Export
    public void remove(K key) {
        cache.invalidate(key);
    }

    @Override
    @HostAccess.Export
    public void remove(Iterable<? extends K> keys) {
        cache.invalidateAll(keys);
    }

    @Override
    @HostAccess.Export
    public void clear() {
        cache.invalidateAll();
    }

    @Override
    @HostAccess.Export
    public long size() {
        return cache.size();
    }
}
