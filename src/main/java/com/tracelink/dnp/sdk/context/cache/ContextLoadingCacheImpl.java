package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.HostAccess;

import java.util.Map;

public class ContextLoadingCacheImpl<K, V> implements ContextCache<K, V> {

    private final LoadingCache<K, V> cache;

    ContextLoadingCacheImpl(LoadingCache<K, V> cache) {
        this.cache = cache;
    }

    @Override
    @HostAccess.Export
    public V get(K key) {
        return Try.of(() -> cache.get(key))
                .getOrElseGet(ign -> null);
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
