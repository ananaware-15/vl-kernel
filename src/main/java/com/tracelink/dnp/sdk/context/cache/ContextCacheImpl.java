package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsAny;
import org.graalvm.polyglot.HostAccess;

import java.util.Map;

@JsClass(displayName = "ContextCache")
public class ContextCacheImpl<K, V> implements ContextCache<K, V> {

    private final Cache<K, V> cache;

    ContextCacheImpl(Cache<K, V> cache) {
        this.cache = cache;
    }

    @JsFunction(description = "Get a value from the cache",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "key",
                            description = "Cache key")
            },
            returnType = @JsReturnType(type = JsAny.class,
                    description = "Returns the value associated with key in this cache, null if not found"))
    @Override
    @HostAccess.Export
    public V get(K key) {
        return cache.getIfPresent(key);
    }

    @JsFunction(description = "Get a value from the cache",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "keys",
                            isArray = true,
                            description = "Cache keys")
            },
            returnType = @JsReturnType(type = GenericTLObject.class,
                    description = "Returns a map of the values associated with keys in this cache"))
    @Override
    @HostAccess.Export
    public Map<K, V> get(Iterable<? extends K> keys) {
        return cache.getAllPresent(keys);
    }

    @JsFunction(description = "Put a value into the cache",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "key",
                            description = "Cache key"),
                    @JsParameter(type = JsAny.class,
                            name = "value",
                            description = "Value to associate with the key")
            },
            returnType = @JsReturnType(type = Void.class))
    @Override
    @HostAccess.Export
    public void put(K key, V value) {
        cache.put(key, value);
    }

    @JsFunction(description = "Copies all of the mappings from the specified map to the cache",
            parameters = {
                    @JsParameter(type = GenericTLObject.class,
                            name = "keyValueMap",
                            description = "Key value map")
            },
            returnType = @JsReturnType(type = Void.class))
    @Override
    @HostAccess.Export
    public void put(Map<K, V> keyValueMap) {
        cache.putAll(keyValueMap);
    }

    @JsFunction(description = "Discards any cached value for key",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "key",
                            description = "Cache key")
            },
            returnType = @JsReturnType(type = Void.class))
    @Override
    @HostAccess.Export
    public void remove(K key) {
        cache.invalidate(key);
    }

    @JsFunction(description = "Discards any cached value for keys",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "keys",
                            isArray = true,
                            description = "Cache keys")
            },
            returnType = @JsReturnType(type = Void.class))
    @Override
    @HostAccess.Export
    public void remove(Iterable<? extends K> keys) {
        cache.invalidateAll(keys);
    }

    @JsFunction(description = "Discards all entries in the cache",
            parameters = {},
            returnType = @JsReturnType(type = Void.class))
    @Override
    @HostAccess.Export
    public void clear() {
        cache.invalidateAll();
    }

    @JsFunction(description = "Returns the approximate number of entries in this cache",
            parameters = {},
            returnType = @JsReturnType(type = Long.class))
    @Override
    @HostAccess.Export
    public long size() {
        return cache.size();
    }
}
