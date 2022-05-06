package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.cache.CacheExpirationPolicy;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.sdk.cache.ContextCacheRepo;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import org.apache.commons.lang3.StringUtils;

import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

public class InstanceCacheClientImpl implements InstanceCacheClient {

    private final ContextCacheRepo cacheRepo;
    private final String cacheName;

    /**
     * Construct InstanceCacheClientImpl.
     *
     * @param moduleContext - Module context
     */
    public InstanceCacheClientImpl(ModuleContext moduleContext) {
        cacheRepo = ModuleCollection.getItem(moduleContext, ContextCacheRepo.class);
        cacheName = String.join("_",
                moduleContext.getModuleName(),
                StringUtils.defaultIfEmpty(moduleContext.getManifestId(), moduleContext.getAppversionId()));
    }

    @Override
    public <K, V> ContextCache<K, V> createCache() {
        if (isCacheCreated()) {
            return getCache();
        }

        Cache<K, V> cache = CacheBuilder.newBuilder().softValues().build();
        ContextCacheImpl<K, V> contextCache = new ContextCacheImpl<>(cache);
        cacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createCache(Function<K, V> loadFunction) {
        if (isCacheCreated()) {
            return getCache();
        }

        LoadingCache<K, V> cache = CacheBuilder.newBuilder().softValues().build(CacheLoader.from(loadFunction::apply));
        ContextLoadingCacheImpl<K, V> contextCache = new ContextLoadingCacheImpl<>(cache);
        cacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createCache(long size,
                                                 CacheExpirationPolicy cacheExpirationPolicy,
                                                 long duration,
                                                 TimeUnit durationUnit) {
        if (isCacheCreated()) {
            return getCache();
        }

        CacheBuilder<K, V> builder = getExpiryCacheBuilder(size, cacheExpirationPolicy,
                duration, durationUnit);
        ContextCache<K, V> contextCache = new ContextCacheImpl<>(builder.build());
        cacheRepo.addCache(cacheName, contextCache);
        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createCache(long size,
                                                 CacheExpirationPolicy cacheExpirationPolicy,
                                                 long duration,
                                                 TimeUnit durationUnit,
                                                 Function<K, V> loadFunction) {
        if (isCacheCreated()) {
            return getCache();
        }

        CacheBuilder<K, V> builder = getExpiryCacheBuilder(size, cacheExpirationPolicy,
                duration, durationUnit);
        LoadingCache<K, V> loadingCache = builder.build(CacheLoader.from(loadFunction::apply));
        ContextCache<K, V> contextCache = new ContextLoadingCacheImpl<>(loadingCache);
        cacheRepo.addCache(cacheName, contextCache);
        return contextCache;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <K, V> ContextCache<K, V> getCache() throws NoSuchElementException {
        return (ContextCache<K, V>) Optional.ofNullable(cacheRepo.getCache(cacheName))
                .orElseThrow(() -> new NoSuchElementException("Cache not created for module"));
    }

    public boolean isCacheCreated() {
        return cacheRepo.hasCache(cacheName);
    }

    private <K, V> CacheBuilder<K, V> getExpiryCacheBuilder(long size,
                                                            CacheExpirationPolicy cacheExpirationPolicy,
                                                            long duration,
                                                            TimeUnit durationUnit) {
        CacheBuilder<Object, Object> builder = CacheBuilder.newBuilder().maximumSize(size).softValues();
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
