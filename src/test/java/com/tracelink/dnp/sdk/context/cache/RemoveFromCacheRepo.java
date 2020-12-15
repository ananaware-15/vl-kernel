package com.tracelink.dnp.sdk.context.cache;

public class RemoveFromCacheRepo {
    public static void removeCache(String name) {
        CacheRepo.removeCache(name);
    }

}