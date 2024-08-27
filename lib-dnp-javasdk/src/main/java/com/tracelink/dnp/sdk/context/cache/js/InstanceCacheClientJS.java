package com.tracelink.dnp.sdk.context.cache.js;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.cache.CacheExpirationPolicy;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.context.cache.InstanceCacheClientBase;
import com.tracelink.dnp.sdk.models.js.JsCacheExpirationPolicy;
import com.tracelink.dnp.sdk.models.js.JsTimeUnit;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;

import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

@JsClass(displayName = "InstanceCacheClient")
public class InstanceCacheClientJS extends InstanceCacheClientBase {

    private final PolyglotInterop interop;
    private ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;

    public InstanceCacheClientJS(ModuleContext moduleContext, PolyglotInterop interop) {
        super(moduleContext, ModuleType.JAVASCRIPT);
        this.interop = interop;
    }

    public void init(ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        this.contextRef = contextRef;
    }

    /**
     * Create a general cache where entries do not expire.
     *
     * @param <K> - Cache key type
     * @return New cache instance; or the existing cache instance if one already exists for the current module
     */
    @JsFunction(description = "Create a general cache where entries do not expire.",
            parameters = {},
            returnType = @JsReturnType(type = ContextCacheJS.class, description = "Context cache"))
    @HostAccess.Export
    public <K> ContextCacheJS<K> createCache() {
        if (isCacheCreated()) {
            return getCache();
        }

        Cache<K, CacheEntry<?>> cache = CacheBuilder.newBuilder().build();
        ContextCacheJS<K> contextCache = new ContextCacheJS<>(cache, interop);
        cacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    /**
     * Create a general cache where entries do not expire, with a function that is called on a cache miss.
     *
     * @param loadFunction - Function to be used for loading values, must never return {@code null}
     * @param <K>          - Cache key type
     * @param <V>          - Cache value type
     * @return New cache instance; or the existing cache instance if one already exists for the current module
     */
    @JsFunction(description = "Create a general cache where entries do not expire, with a function that is called on "
            + "a cache miss.",
            parameters = {
                    @JsParameter(type = JsKeyLoader.class,
                            name = "loadFunction",
                            description = "Function to call to load a value for a key")
            },
            returnType = @JsReturnType(type = ContextCacheJS.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCacheJS<K> createCache(Function<K, V> loadFunction) {
        if (isCacheCreated()) {
            return getCache();
        }

        checkContext();
        contextRef.retain();

        LoadingCache<K, CacheEntry<?>> cache = CacheBuilder.newBuilder()
                .build(CacheLoader.from(key -> loadValue(key, loadFunction)));
        ContextLoadingCacheJS<K> contextCache = new ContextLoadingCacheJS<>(cache, interop);
        cacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    /**
     * Create a general cache where entries are automatically removed from the cache once a fixed duration has
     * elapsed after the entry's creation or the most recent replacement of its value.
     *
     * @param size         - Maximum cache size
     * @param duration     - The length of time after an entry is last accessed that it should be automatically removed
     * @param durationUnit - The unit that {@code expireTime} is expressed in
     * @param <K>          - Cache key type
     * @return New cache instance; or the existing cache instance if one already exists for the current module
     */
    @JsFunction(description = "Create a general cache where entries are automatically removed from the cache once a "
            + "fixed duration has elapsed after the entry's creation or the most recent replacement of its value.",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "size",
                            description = "Cache maximum size"),
                    @JsParameter(type = Long.class,
                            name = "duration",
                            description = "The length of time after an entry is last accessed that it should be "
                                    + "automatically removed"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "durationUnit",
                            description = "The unit that 'duration' is expressed in")
            },
            returnType = @JsReturnType(type = ContextCacheJS.class, description = "Context cache"))
    @HostAccess.Export
    public <K> ContextCacheJS<K> createCache(long size, long duration, String durationUnit) {
        return createCache(size, CacheExpirationPolicy.TIME_AFTER_LAST_WRITE.name(), duration, durationUnit);
    }

    /**
     * Create a general cache where entries are automatically removed from the cache once a fixed duration has
     * elapsed after the entry's creation or the most recent replacement of its value, with a
     * function that is called on a cache miss.
     *
     * @param size         - Maximum cache size
     * @param duration     - The length of time after an entry is last accessed that it should be automatically removed
     * @param durationUnit - The unit that {@code expireTime} is expressed in
     * @param loadFunction - Function to be used for loading values, must never return {@code null}
     * @param <K>          - Cache key type
     * @param <V>          - Cache value type
     * @return New cache instance; or the existing cache instance if one already exists for the current module
     */
    @JsFunction(description = "Create a general cache where entries are automatically removed from the cache once a "
            + "fixed duration has elapsed after the entry's creation or the most recent replacement of its value, with "
            + "a function that is called on a cache miss.",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "size",
                            description = "Cache maximum size"),
                    @JsParameter(type = Long.class,
                            name = "duration",
                            description = "The length of time after an entry is last accessed that it should be "
                                    + "automatically removed"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "durationUnit",
                            description = "The unit that 'duration' is expressed in"),
                    @JsParameter(type = JsKeyLoader.class,
                            name = "loadFunction",
                            description = "Function to call to load a value for a key")
            },
            returnType = @JsReturnType(type = ContextCacheJS.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCacheJS<K> createCache(long size,
                                                long duration,
                                                String durationUnit,
                                                Function<K, V> loadFunction) {
        return createCache(size, CacheExpirationPolicy.TIME_AFTER_LAST_WRITE.name(),
                duration, durationUnit, loadFunction);
    }

    /**
     * Create a general cache where entries are automatically removed from the cache once a fixed duration has
     * elapsed after the entry's creation, the most recent replacement of its value or its last access based upon
     * provided cacheExpirationPolicy,
     *
     * @param size                  - Maximum cache size
     * @param cacheExpirationPolicy - Suggests cache eviction should be done at fixed duration after last access
     *                              or most recent replacement
     * @param duration              - The length of time after an entry is last accessed that it should be
     *                              automatically removed
     * @param durationUnit          - The unit that {@code expireTime} is expressed in
     * @param <K>                   - Cache key type
     * @return New cache instance; or the existing cache instance if one already exists for the current module
     */
    @JsFunction(description = "Create a general cache where entries are automatically removed from the cache once a "
            + "fixed duration has elapsed after the entry's creation, the most recent replacement of its value or its "
            + "last access based upon provided cacheExpirationPolicy.",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "size",
                            description = "Cache maximum size"),
                    @JsParameter(type = JsCacheExpirationPolicy.class,
                            name = "cacheExpirationPolicy",
                            description = "Type of CacheExpirationPolicy representing duration based policies after "
                                    + "last access or last write to evict cache entry"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "durationUnit",
                            description = "The unit that 'duration' is expressed in")
            },
            returnType = @JsReturnType(type = ContextCacheJS.class, description = "Context cache"))
    @HostAccess.Export
    public <K> ContextCacheJS<K> createCache(long size,
                                             String cacheExpirationPolicy,
                                             long duration,
                                             String durationUnit) {
        if (isCacheCreated()) {
            return getCache();
        }

        CacheBuilder<K, CacheEntry<?>> builder = getExpiryCacheBuilder(size,
                JsCacheExpirationPolicy.convert(cacheExpirationPolicy), duration, JsTimeUnit.convert(durationUnit));
        ContextCacheJS<K> contextCache = new ContextCacheJS<>(builder.build(), interop);
        cacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    /**
     * Create a general cache where entries are automatically removed from the cache once a fixed duration has
     * elapsed after the entry's creation, the most recent replacement of its value or its last access based upon
     * provided cacheExpirationPolicy, with a function that is called on a cache miss.
     *
     * @param size                  - Maximum cache size
     * @param cacheExpirationPolicy - Suggests cache eviction should be done at fixed duration after last access
     *                              or most recent replacement
     * @param duration              - The length of time after an entry is last accessed that it should be
     *                              automatically removed
     * @param durationUnit          - The unit that {@code expireTime} is expressed in
     * @param loadFunction          - Function to be used for loading values, must never return {@code null}
     * @param <K>                   - Cache key type
     * @param <V>                   - Cache value type
     * @return New cache instance; or the existing cache instance if one already exists for the current module
     */
    @JsFunction(description = "Create a general cache where entries are automatically removed from the cache once a "
            + "fixed duration has elapsed after the entry's creation, the most recent replacement of its value or its "
            + "last access based upon provided cacheExpirationPolicy, with a function that is called on a cache miss.",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "size",
                            description = "Cache maximum size"),
                    @JsParameter(type = JsCacheExpirationPolicy.class,
                            name = "cacheExpirationPolicy",
                            description = "Type of CacheExpirationPolicy representing duration based policies after "
                                    + "last access or last write to evict cache entry"),
                    @JsParameter(type = Long.class,
                            name = "duration",
                            description = "The length of time after an entry is last accessed that it should be "
                                    + "automatically removed"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "durationUnit",
                            description = "The unit that 'duration' is expressed in"),
                    @JsParameter(type = JsKeyLoader.class,
                            name = "loadFunction",
                            description = "Function to call to load a value for a key")
            },
            returnType = @JsReturnType(type = ContextCacheJS.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCacheJS<K> createCache(long size,
                                                String cacheExpirationPolicy,
                                                long duration,
                                                String durationUnit,
                                                Function<K, V> loadFunction) {
        if (isCacheCreated()) {
            return getCache();
        }

        checkContext();
        contextRef.retain();

        CacheBuilder<K, CacheEntry<?>> builder = getExpiryCacheBuilder(size,
                JsCacheExpirationPolicy.convert(cacheExpirationPolicy), duration, JsTimeUnit.convert(durationUnit));
        ContextLoadingCacheJS<K> contextCache = new ContextLoadingCacheJS<>(
                builder.build(CacheLoader.from(key -> loadValue(key, loadFunction))), interop);
        cacheRepo.addCache(cacheName, contextCache);

        return contextCache;
    }

    /**
     * Return the cache instance for the module.
     *
     * @param <K> - Cache key type
     * @return Existing cache instance
     * @throws NoSuchElementException If cache was not first created using one of the {@code createCache} methods.
     */
    @SuppressWarnings("unchecked")
    @JsFunction(description = "Return the cache instance for the module.",
            parameters = {},
            returnType = @JsReturnType(type = ContextCacheJS.class))
    @HostAccess.Export
    public <K> ContextCacheJS<K> getCache() throws NoSuchElementException {
        return (ContextCacheJS<K>) Optional.ofNullable(cacheRepo.getCache(cacheName))
                .orElseThrow(() -> new NoSuchElementException("Cache not created for module"));
    }

    private void checkContext() {
        if (Objects.isNull(contextRef)) {
            throw new IllegalStateException("InstanceCacheClientJS not initialized");
        }
    }

    @SuppressWarnings("unchecked")
    private <K, V> CacheEntry<?> loadValue(K key, Function<K, V> loadFunction) {
        V value = null;
        if (contextRef.isActive()) {
            var context = contextRef.contents();
            context.enter();
            try {
                value = loadFunction.apply(key);
            } finally {
                context.leave();
            }
        }

        CacheEntry<?> result;
        if (value instanceof JsonObject) {
            TLJsonObject tlJsonObject = TLJsonObject.of(((JsonObject) value).getMap());
            result = new JsonObjectCacheEntry(tlJsonObject, interop);
        } else if (value instanceof TLJsonObject) {
            result = new JsonObjectCacheEntry((TLJsonObject) value, interop);
        } else if (value instanceof Map) {
            TLJsonObject obj = TLJsonObject.of((Map<String, Object>) value);
            result = new JsonObjectCacheEntry(obj, interop);
        } else {
            result = new CacheEntry<>(value);
        }

        return result;
    }

    @JsClass(displayName = "(key: any) => any")
    private static class JsKeyLoader {
    }
}
