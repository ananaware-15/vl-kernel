package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.cache.CacheExpirationPolicy;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;

import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

public class InstanceCacheClientImpl extends InstanceCacheClientBase implements InstanceCacheClient {

    /**
     * Construct InstanceCacheClientImpl.
     *
     * @param moduleContext - Module context
     */
    public InstanceCacheClientImpl(ModuleContext moduleContext) {
        super(moduleContext, ModuleType.JAVA);
    }

    @Override
    public <K, V> ContextCache<K, V> createCache() {
        if (isCacheCreated()) {
            return getCache();
        }

        Cache<K, V> cache = CacheBuilder.newBuilder().build();
        ContextCacheImpl<K, V> contextCache = new ContextCacheImpl<>(cache);
        cacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    @Override
    public <K, V> ContextCache<K, V> createCache(Function<K, V> loadFunction) {
        if (isCacheCreated()) {
            return getCache();
        }

        LoadingCache<K, V> cache = CacheBuilder.newBuilder().build(CacheLoader.from(loadFunction::apply));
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
        ContextCacheImpl<K, V> contextCache = new ContextCacheImpl<>(builder.build());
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
        ContextCacheImpl<K, V> contextCache = new ContextLoadingCacheImpl<>(loadingCache);
        cacheRepo.addCache(cacheName, contextCache);
        return contextCache;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <K, V> ContextCache<K, V> getCache() throws NoSuchElementException {
        return (ContextCache<K, V>) Optional.ofNullable(cacheRepo.getCache(cacheName))
                .orElseThrow(() -> new NoSuchElementException("Cache not created for module"));
    }
}
