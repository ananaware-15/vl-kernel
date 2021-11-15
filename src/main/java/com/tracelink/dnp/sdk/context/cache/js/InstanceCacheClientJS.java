package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.context.cache.CacheExpirationPolicy;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.cache.ContextCacheImpl;
import com.tracelink.dnp.sdk.models.js.JsTimeUnit;
import org.graalvm.polyglot.HostAccess;

import java.util.NoSuchElementException;
import java.util.function.Function;

@JsClass(displayName = "InstanceCacheClient")
public class InstanceCacheClientJS {

    private final InstanceCacheClient delegate;

    public InstanceCacheClientJS(InstanceCacheClient delegate) {
        this.delegate = delegate;
    }

    @JsFunction(description = "Create cache with default parameters",
            parameters = {},
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache() {
        return delegate.createCache();
    }

    @JsFunction(description = "Create cache with a function to call to load a value for a key",
            parameters = {
                    @JsParameter(type = JsKeyLoader.class,
                            name = "loadFunction",
                            description = "Function to call to load a value for a key")
            },
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(Function<K, V> loadFunction) {
        return delegate.createCache(loadFunction);
    }

    @JsFunction(description = "Create cache with expire after access time",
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

    @JsFunction(description = "Create cache with expire after access time and load function",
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
        return delegate.createCache(size, duration, JsTimeUnit.convert(durationUnit), loadFunction);
    }

    @JsFunction(description = "Create cache with expire after {access time or last write}",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "size",
                            description = "Cache maximum size"),
                    @JsParameter(type = CacheExpirationPolicy.class,
                            name = "cacheExpirationPolicy",
                            description = "Type of CacheExpirationPolicy representing duration based policies after "
                                    + "last access or last write to evict cache entry"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "durationUnit",
                            description = "The unit that 'duration' is expressed in"),
                    @JsParameter(type = JsKeyLoader.class,
                            name = "loadFunction",
                            description = "Function to call to load a value for a key")
            },
            returnType = @JsReturnType(type = ContextCacheImpl.class, description = "Context cache"))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(long size, long duration, CacheExpirationPolicy cacheExpirationPolicy,
                                                 String durationUnit) {
        return delegate.createExpiryCache(size, cacheExpirationPolicy, duration, JsTimeUnit.convert(durationUnit));
    }

    @JsFunction(description = "Create cache with expire after {access time or last write} and load function",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "size",
                            description = "Cache maximum size"),
                    @JsParameter(type = CacheExpirationPolicy.class,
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
    public <K, V> ContextCache<K, V> createCache(long size, CacheExpirationPolicy cacheExpirationPolicy,
                                                 long duration, String durationUnit, Function<K, V> loadFunction) {
        return delegate.createExpiryCache(size, cacheExpirationPolicy, duration,
                JsTimeUnit.convert(durationUnit), loadFunction);
    }


    @JsFunction(description = "Get the already created cache",
            parameters = {},
            returnType = @JsReturnType(type = ContextCacheImpl.class))
    @HostAccess.Export
    public <K, V> ContextCache<K, V> getCache()
            throws NoSuchElementException {
        return delegate.getCache();
    }

    @JsClass(displayName = "(key: any) => any")
    private static class JsKeyLoader {
    }
}
