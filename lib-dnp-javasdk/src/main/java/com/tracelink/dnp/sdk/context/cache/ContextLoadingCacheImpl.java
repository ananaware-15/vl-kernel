package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableMap;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Map;

public class ContextLoadingCacheImpl<K, V> extends ContextCacheImpl<K, V> implements ContextCache<K, V> {

    private final LoadingCache<K, V> cache;

    ContextLoadingCacheImpl(LoadingCache<K, V> cache) {
        super(cache);
        this.cache = cache;
    }

    /**
     * Returns the value associated with key in this cache, or try to load the value if there is no
     * cached value for key. If the an error is encountered while loading the cache then null is returned
     *
     * @param key Key
     * @return Value associated with key or null
     */
    @Override
    public V get(K key) {
        return Try.of(() -> cache.get(key))
                .getOrElseGet(ign -> null);
    }

    @Override
    public Map<K, V> get(Iterable<? extends K> keys) {
        return Try.of(() -> cache.getAll(keys))
                .getOrElseGet(ex -> ImmutableMap.of());
    }
}
