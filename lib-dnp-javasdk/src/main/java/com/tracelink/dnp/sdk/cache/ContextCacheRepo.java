package com.tracelink.dnp.sdk.cache;

import com.google.common.collect.Maps;

import java.util.Map;

public class ContextCacheRepo {

    private final Map<String, SdkContextCache<?, ?>> cacheMap = Maps.newConcurrentMap();

    public ContextCacheRepo() {
    }

    public void addCache(String name, SdkContextCache<?, ?> cache) {
        cacheMap.put(name, cache);
    }

    public SdkContextCache<?, ?> getCache(String name) {
        return cacheMap.get(name);
    }

    public boolean hasCache(String name) {
        return cacheMap.containsKey(name);
    }

    public void removeCache(String name) {
        cacheMap.remove(name);
    }
}
