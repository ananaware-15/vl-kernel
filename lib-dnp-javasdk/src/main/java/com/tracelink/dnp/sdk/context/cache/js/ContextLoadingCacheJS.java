package com.tracelink.dnp.sdk.context.cache.js;

import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableMap;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.Map;
import java.util.stream.Collectors;

public class ContextLoadingCacheJS<K> extends ContextCacheJS<K> {

    private final LoadingCache<K, CacheEntry<?>> cache;

    ContextLoadingCacheJS(LoadingCache<K, CacheEntry<?>> cache, PolyglotInterop interop) {
        super(cache, interop);
        this.cache = cache;
    }

    /**
     * Returns the value associated with key in this cache, or try to load the value if there is no
     * cached value for key. If the an error is encountered while loading the cache then null is returned
     *
     * @param key Key
     * @return Value associated with key or null
     */
    @Override
    @HostAccess.Export
    public Value get(K key) {
        return Try.of(() -> cache.get(key))
                .map(CacheEntry::getValue)
                .getOrElseGet(ign -> null);
    }

    @Override
    @HostAccess.Export
    public Value get(Iterable<? extends K> keys) {
        Map<String, Object> values = Try.of(() -> cache.getAll(keys))
                .map(map -> map.entrySet().stream()
                        .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                        .map(entry -> Pair.of(entry.getKey().toString(), (Object) entry.getValue().getValue()))
                        .collect(Collectors.toMap(Pair::getKey, Pair::getValue)))
                .getOrElseGet(ex -> ImmutableMap.of());
        return Value.asValue(ProxyObject.fromMap(values));
    }
}
