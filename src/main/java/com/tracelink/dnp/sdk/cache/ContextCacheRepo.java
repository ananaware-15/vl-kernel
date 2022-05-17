package com.tracelink.dnp.sdk.cache;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.cache.ContextCache;

import java.util.Map;

public class ContextCacheRepo {

    private final Map<String, ContextCache<?, ?>> cacheMap = Maps.newConcurrentMap();

    public ContextCacheRepo() {
    }

    public void addCache(String name, ContextCache<?, ?> cache) {
        cacheMap.put(name, cache);
    }

    public ContextCache<?, ?> getCache(String name) {
        return cacheMap.get(name);
    }

    public boolean hasCache(String name) {
        return cacheMap.containsKey(name);
    }

    public void removeCache(String name) {
        cacheMap.remove(name);
    }
}
