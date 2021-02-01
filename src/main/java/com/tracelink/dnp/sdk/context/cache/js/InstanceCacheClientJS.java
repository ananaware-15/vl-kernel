package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import org.graalvm.polyglot.HostAccess;

import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

public class InstanceCacheClientJS {

    private final InstanceCacheClient delegate;

    public InstanceCacheClientJS(InstanceCacheClient delegate) {
        this.delegate = delegate;
    }

    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache() {
        return delegate.createCache();
    }

    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(Function<K, V> loadFunction) {
        return delegate.createCache(loadFunction);
    }

    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(long size, long duration, TimeUnit durationUnit) {
        return delegate.createCache(size, duration, durationUnit);
    }

    @HostAccess.Export
    public <K, V> ContextCache<K, V> createCache(long size,
                                                 long duration,
                                                 TimeUnit durationUnit,
                                                 Function<K, V> loadFunction) {
        return delegate.createCache(size, duration, durationUnit, loadFunction);
    }

    @HostAccess.Export
    public <K, V> ContextCache<K, V> getCache()
            throws NoSuchElementException {
        return delegate.getCache();
    }
}
