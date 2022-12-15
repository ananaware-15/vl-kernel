package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.cache.ContextCacheImpl;
import com.tracelink.dnp.sdk.context.cache.InstanceCacheClientImpl;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.models.js.JsCacheExpirationPolicy;
import com.tracelink.dnp.sdk.models.js.JsTimeUnit;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import org.graalvm.polyglot.HostAccess;

import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.Function;

@JsClass(displayName = "InstanceCacheClient")
public class InstanceCacheClientJS {

    private final InstanceCacheClientImpl delegate;
    private ReferencedObject<GraalContext> graalContextRef;

    public InstanceCacheClientJS(InstanceCacheClient delegate) {
        this.delegate = (InstanceCacheClientImpl) delegate;
    }

    public void init(ReferencedObject<GraalContext> graalContextRef) {
        this.graalContextRef = graalContextRef;
    }

    /**
     * Create a general cache where entries do not expire.
     *
     * @param <K> - Cache key type
     * @param <V> - Cache value type
     * @return New cache instance; or the existing cache instance if one already exists for the current module
     */
    @JsFunction(description = "Create a general cache where entries do not expire.",
            parameters = {},
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache() {
        return delegate.createCache();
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
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(Function<K, V> loadFunction) {
        if (delegate.isCacheCreated()) {
            return delegate.getCache();
        } else {
            checkContext();
            graalContextRef.retain();

            return delegate.createCache((key) -> loadValue(key, loadFunction));
        }
    }

    /**
     * Create a general cache where entries are automatically removed from the cache once a fixed duration has
     * elapsed after the entry's creation or the most recent replacement of its value.
     *
     * @param size         - Maximum cache size
     * @param duration     - The length of time after an entry is last accessed that it should be automatically removed
     * @param durationUnit - The unit that {@code expireTime} is expressed in
     * @param <K>          - Cache key type
     * @param <V>          - Cache value type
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
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(long size, long duration, String durationUnit) {
        return delegate.createCache(size, duration, JsTimeUnit.convert(durationUnit));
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
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(long size,
                                                 long duration,
                                                 String durationUnit,
                                                 Function<K, V> loadFunction) {
        if (delegate.isCacheCreated()) {
            return delegate.getCache();
        } else {
            checkContext();
            graalContextRef.retain();

            return delegate.createCache(size, duration, JsTimeUnit.convert(durationUnit),
                    (key) -> loadValue(key, loadFunction));
        }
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
     * @param <V>                   - Cache value type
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
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(long size,
                                                 String cacheExpirationPolicy,
                                                 long duration,
                                                 String durationUnit) {
        return delegate.createCache(size, JsCacheExpirationPolicy.convert(cacheExpirationPolicy),
                duration, JsTimeUnit.convert(durationUnit));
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
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(long size,
                                                 String cacheExpirationPolicy,
                                                 long duration,
                                                 String durationUnit,
                                                 Function<K, V> loadFunction) {
        if (delegate.isCacheCreated()) {
            return delegate.getCache();
        } else {
            checkContext();
            graalContextRef.retain();

            return delegate.createCache(size, JsCacheExpirationPolicy.convert(cacheExpirationPolicy), duration,
                    JsTimeUnit.convert(durationUnit), (key) -> loadValue(key, loadFunction));
        }
    }

    /**
     * Return the cache instance for the module.
     *
     * @param <K> - Cache key type
     * @param <V> - Cache value type
     * @return Existing cache instance
     * @throws NoSuchElementException If cache was not first created using one of the {@code createCache} methods.
     */
    @JsFunction(description = "Return the cache instance for the module.",
            parameters = {},
            returnType = @JsReturnType(type = ContextCacheImpl.class))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> getCache() throws NoSuchElementException {
        return delegate.getCache();
    }

    private void checkContext() {
        if (Objects.isNull(graalContextRef)) {
            throw new IllegalStateException("InstanceCacheClientJS not initialized");
        }
    }

    private <K, V> V loadValue(K key, Function<K, V> loadFunction) {
        V value = null;
        if (graalContextRef.isActive()) {
            var context = graalContextRef.data();
            context.enter();
            try {
                value = loadFunction.apply(key);
            } finally {
                context.leave();
            }
        }

        return value;
    }

    @JsClass(displayName = "(key: any) => any")
    private static class JsKeyLoader {
    }
}
