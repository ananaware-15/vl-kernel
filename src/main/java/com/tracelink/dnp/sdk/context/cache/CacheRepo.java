package com.tracelink.dnp.sdk.context.cache;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.cache.ContextCache;

import java.util.Map;

class CacheRepo {

    private static final CacheRepo INSTANCE = new CacheRepo();
    private final Map<String, ContextCache<?, ?>> cacheMap = Maps.newHashMap();

    private CacheRepo() {
    }

    static void addCache(String name, ContextCache<?, ?> cache) {
        INSTANCE.cacheMap.put(name, cache);
    }

    static ContextCache<?, ?> getCache(String name) {
        return INSTANCE.cacheMap.get(name);
    }

    static boolean hasCache(String name) {
        return INSTANCE.cacheMap.containsKey(name);
    }

    static void removeCache(String name) {
        INSTANCE.cacheMap.remove(name);
    }
}
