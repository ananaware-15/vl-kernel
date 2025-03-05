package com.tracelink.dnp.sdk.context.cache.js;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.cache.SdkContextCache;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsAny;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.Map;
import java.util.stream.Collectors;

@JsClass(displayName = "ContextCache")
public class ContextCacheJS<K> implements SdkContextCache<K, CacheEntry<?>> {

    private final Cache<K, CacheEntry<?>> cache;
    private final PolyglotInterop interop;

    ContextCacheJS(Cache<K, CacheEntry<?>> cache, PolyglotInterop interop) {
        this.cache = cache;
        this.interop = interop;
    }

    /**
     * Returns the value associated with {@code key} in this cache, or {@code null} if there is no
     * cached value for {@code key}.
     *
     * @param key - Cache key
     * @return Value in cache
     */
    @JsFunction(description = "Get a value from the cache",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "key",
                            description = "Cache key")
            },
            returnType = @JsReturnType(type = JsAny.class,
                    description = "Returns the value associated with key in this cache, null if not found"))
    @HostAccess.Export
    public Value get(K key) {
        return Try.ofNullable(cache.getIfPresent(key))
                .map(CacheEntry::getValue)
                .orElse(Value.asValue(null));
    }

    /**
     * Returns a map of the values associated with {@code keys} in this cache.
     *
     * @param keys - Cache keys to retrieve
     * @return Map of key/value pairs
     */
    @JsFunction(description = "Get values from the cache",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "keys",
                            isArray = true,
                            description = "Cache keys")
            },
            returnType = @JsReturnType(type = GenericTLObject.class,
                    description = "Returns a map of the values associated with keys in this cache"))
    @HostAccess.Export
    public Value get(Iterable<? extends K> keys) {
        Map<String, Object> values = cache.getAllPresent(keys).entrySet().stream()
                .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                .map(entry -> Pair.of(entry.getKey().toString(), entry.getValue().getValue()))
                .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
        return Value.asValue(ProxyObject.fromMap(values));
    }

    /**
     * Associates {@code value} with {@code key} in this cache. If the cache previously contained a
     * value associated with {@code key}, the old value is replaced by {@code value}.
     *
     * @param key   - Cache key
     * @param value - Value to associate with key
     */
    @SuppressWarnings("unchecked")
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
    @HostAccess.Export
    public void put(K key, Value value) {
        Object valObj = Try.ofNullable(value)
                .map(val -> val.as(Object.class))
                .getOrElseGet(ex -> null);
        if (valObj instanceof JsonObject) {
            TLJsonObject tlJsonObject = TLJsonObject.of(((JsonObject) valObj).getMap());
            cache.put(key, new JsonObjectCacheEntry(tlJsonObject, interop));
        } else if (valObj instanceof TLJsonObject) {
            cache.put(key, new JsonObjectCacheEntry((TLJsonObject) valObj, interop));
        } else if (valObj instanceof Map) {
            TLJsonObject obj = TLJsonObject.of((Map<String, Object>) valObj);
            cache.put(key, new JsonObjectCacheEntry(obj, interop));
        } else {
            cache.put(key, new CacheEntry<>(value));
        }
    }

    /**
     * Copies all of the mappings from the specified map to the cache. The effect of this call is
     * equivalent to that of calling {@code put(k, v)} on this map once for each mapping from key
     * {@code k} to value {@code v} in the specified map. The behavior of this operation is undefined
     * if the specified map is modified while the operation is in progress.
     *
     * @param keyValueMap - Map of key/value pairs
     */
    @JsFunction(description = "Copies all of the mappings from the specified map to the cache",
            parameters = {
                    @JsParameter(type = GenericTLObject.class,
                            name = "keyValueMap",
                            description = "Key value map")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void put(Map<K, Value> keyValueMap) {
        keyValueMap.forEach(this::put);
    }

    /**
     * Discards any cached value for {@code key}.
     *
     * @param key - Cache key to invalidate
     */
    @JsFunction(description = "Discards any cached value for key",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "key",
                            description = "Cache key")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void remove(K key) {
        cache.invalidate(key);
    }

    /**
     * Discards any cached values for {@code keys}.
     *
     * @param keys - Cache keys to invalidate
     */
    @JsFunction(description = "Discards any cached value for keys",
            parameters = {
                    @JsParameter(type = JsAny.class,
                            name = "keys",
                            isArray = true,
                            description = "Cache keys")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void remove(Iterable<? extends K> keys) {
        cache.invalidateAll(keys);
    }

    /**
     * Discards all entries in the cache.
     */
    @JsFunction(description = "Discards all entries in the cache",
            parameters = {},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void clear() {
        cache.invalidateAll();
    }

    /**
     * Returns the approximate number of entries in this cache.
     *
     * @return Number of entries in the cache
     */
    @JsFunction(description = "Returns the approximate number of entries in this cache",
            parameters = {},
            returnType = @JsReturnType(type = Long.class))
    @HostAccess.Export
    public long size() {
        return cache.size();
    }
}
