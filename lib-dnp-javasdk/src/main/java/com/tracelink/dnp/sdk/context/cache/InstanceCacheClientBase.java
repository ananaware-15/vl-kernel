package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.CacheBuilder;
import com.tracelink.dnp.api.context.cache.CacheExpirationPolicy;
import com.tracelink.dnp.sdk.cache.ContextCacheRepo;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.ModuleCollection;

import java.util.concurrent.TimeUnit;

public class InstanceCacheClientBase {

    protected final ContextCacheRepo cacheRepo;
    protected final String cacheName;

    /**
     * Construct InstanceCacheClientBase.
     *
     * @param moduleContext - Module context
     */
    public InstanceCacheClientBase(ModuleContext moduleContext) {
        cacheRepo = ModuleCollection.getItem(moduleContext, ContextCacheRepo.class);
        cacheName = String.join("_",
                moduleContext.getModuleName(),
                moduleContext.getManifestId());
    }

    protected boolean isCacheCreated() {
        return cacheRepo.hasCache(cacheName);
    }

    protected <K, V> CacheBuilder<K, V> getExpiryCacheBuilder(long size,
                                                              CacheExpirationPolicy cacheExpirationPolicy,
                                                              long duration,
                                                              TimeUnit durationUnit) {
        CacheBuilder<Object, Object> builder = CacheBuilder.newBuilder().maximumSize(size);
        switch (cacheExpirationPolicy) {
            case NO_EXPIRY:
                break;
            case TIME_AFTER_LAST_ACCESS:
                builder.expireAfterAccess(duration, durationUnit);
                break;
            case TIME_AFTER_LAST_WRITE:
                builder.expireAfterWrite(duration, durationUnit);
                break;
            default:
                throw new IllegalArgumentException("Unknown CacheExpirationPolicy: " + cacheExpirationPolicy);
        }

        //noinspection unchecked
        return (CacheBuilder<K, V>) builder;
    }
}
