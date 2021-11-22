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
        return createExpiryCache(size, CacheExpirationPolicy.TIME_AFTER_LAST_ACCESS, duration, durationUnit);
    }

    @Override
    public <K, V> ContextCache<K, V> createCache(long size, long duration,
                                                 TimeUnit durationUnit, Function<K, V> loadFunction) {
        return createExpiryCache(size, CacheExpirationPolicy.TIME_AFTER_LAST_ACCESS,
                duration, durationUnit, loadFunction);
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
        if (CacheRepo.hasCache(cacheName)) {
            return getCache();
        }
        CacheBuilder<Object, Object> builder = getExpiryCacheBuilder(size, cacheExpirationPolicy,
                duration, durationUnit);
        ContextCache<K, V> contextCache = new ContextCacheImpl<>(builder.build());
        CacheRepo.addCache(cacheName, contextCache);
        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createExpiryCache(long size, CacheExpirationPolicy cacheExpirationPolicy,
                                                       long duration, TimeUnit durationUnit,
                                                       Function<K, V> loadFunction) {
        if (CacheRepo.hasCache(cacheName)) {
            return getCache();
        }
        CacheBuilder<Object, Object> builder = getExpiryCacheBuilder(size, cacheExpirationPolicy,
                duration, durationUnit);
        LoadingCache<K, V> loadingCache = builder.build(CacheLoader.from(loadFunction::apply));
        ContextCache<K, V> contextCache = new ContextLoadingCacheImpl<>(loadingCache);
        CacheRepo.addCache(cacheName, contextCache);
        return contextCache;
    }

    private <K, V> CacheBuilder<K, V> getExpiryCacheBuilder(long size, CacheExpirationPolicy cacheExpirationPolicy,
                                                            long duration, TimeUnit durationUnit) {
        CacheBuilder builder = CacheBuilder.newBuilder().maximumSize(size);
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
        return builder;
    }
}
