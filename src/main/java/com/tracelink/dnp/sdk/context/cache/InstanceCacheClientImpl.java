package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.cache.CacheExpirationPolicy;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.apache.commons.lang3.StringUtils;

import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

public class InstanceCacheClientImpl implements InstanceCacheClient {

    private final String cacheName;

    /**
     * Construct InstanceCacheClientImpl.
     *
     * @param moduleContext - Module context
     */
    public InstanceCacheClientImpl(ModuleContext moduleContext) {
        cacheName = String.join("_",
                moduleContext.getModuleName(),
                StringUtils.defaultIfEmpty(moduleContext.getManifestId(), moduleContext.getAppversionId()));
    }

    @Override
    public <K, V> ContextCache<K, V> createCache() {
        if (CacheRepo.hasCache(cacheName)) {
            return getCache();
        }

        Cache<K, V> cache = CacheBuilder.newBuilder().build();
        ContextCacheImpl<K, V> contextCache = new ContextCacheImpl<>(cache);
        CacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createCache(Function<K, V> loadFunction) {
        if (CacheRepo.hasCache(cacheName)) {
            return getCache();
        }

        LoadingCache<K, V> cache = CacheBuilder.newBuilder().build(CacheLoader.from(loadFunction::apply));
        ContextLoadingCacheImpl<K, V> contextCache = new ContextLoadingCacheImpl<>(cache);
        CacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createCache(long size, long duration, TimeUnit durationUnit) {
        if (CacheRepo.hasCache(cacheName)) {
            return getCache();
        }

        Cache<K, V> cache = CacheBuilder.newBuilder()
                .maximumSize(size)
                .expireAfterAccess(duration, durationUnit)
                .build();
        ContextCacheImpl<K, V> contextCache = new ContextCacheImpl<>(cache);
        CacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createCache(long size,
                                                 long duration,
                                                 TimeUnit durationUnit,
                                                 Function<K, V> loadFunction) {

        if (CacheRepo.hasCache(cacheName)) {
            return getCache();
        }

        LoadingCache<K, V> cache = CacheBuilder.newBuilder()
                .maximumSize(size)
                .expireAfterAccess(duration, durationUnit)
                .build(CacheLoader.from(loadFunction::apply));
        ContextLoadingCacheImpl<K, V> contextCache = new ContextLoadingCacheImpl<>(cache);
        CacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <K, V> ContextCache<K, V> getCache() throws NoSuchElementException {
        return (ContextCache<K, V>) Optional.ofNullable(CacheRepo.getCache(cacheName))
                .orElseThrow(() -> new NoSuchElementException("Cache not created for module"));
    }

    @Override
    public <K, V> ContextCache<K, V> createExpiryCache(long size, CacheExpirationPolicy cacheExpirationPolicy,
                                                       long duration, TimeUnit durationUnit) {
        if (CacheExpirationPolicy.TIME_AFTER_LAST_ACCESS.equals(cacheExpirationPolicy)) {
            return createCache(size, duration, durationUnit);
        }

        if (CacheRepo.hasCache(cacheName)) {
            return getCache();
        }

        Cache<K, V> cache = CacheBuilder.newBuilder()
                .maximumSize(size)
                .expireAfterWrite(duration, durationUnit)
                .build();
        ContextCacheImpl<K, V> contextCache = new ContextCacheImpl<>(cache);
        CacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createExpiryCache(long size, CacheExpirationPolicy cacheExpirationPolicy,
                                                       long duration, TimeUnit durationUnit,
                                                       Function<K, V> loadFunction) {
        if (CacheExpirationPolicy.TIME_AFTER_LAST_ACCESS.equals(cacheExpirationPolicy)) {
            return createCache(size, duration, durationUnit, loadFunction);
        }

        if (CacheRepo.hasCache(cacheName)) {
            return getCache();
        }

        LoadingCache<K, V> cache = CacheBuilder.newBuilder()
                .maximumSize(size)
                .expireAfterWrite(duration, durationUnit)
                .build(CacheLoader.from(loadFunction::apply));
        ContextLoadingCacheImpl<K, V> contextCache = new ContextLoadingCacheImpl<>(cache);
        CacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }
}
