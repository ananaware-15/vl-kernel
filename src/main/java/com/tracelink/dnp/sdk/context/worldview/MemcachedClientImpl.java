package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Map;
import java.util.Set;

public class MemcachedClientImpl implements MemcachedClient {
    MemcachedClientDelegate memcachedClientDelegate;
    ContextLogger logger;

    public MemcachedClientImpl(MemcachedClientDelegate memcachedClientDelegate,
                               ContextLogger logger) {
        this.memcachedClientDelegate = memcachedClientDelegate;
        this.logger = logger;
    }

    @Override
    public Try<String> get(String key) {
        return Try.of(() -> memcachedClientDelegate.get(key, logger).blockingGet());
    }

    @Override
    public Try<Map<String, String>> get(Set<String> keys) {
        return Try.of(() -> memcachedClientDelegate.get(keys, logger).blockingGet());
    }

    @Override
    public Try<Boolean> set(String key, String val) {
        return Try.of(() -> memcachedClientDelegate.set(key, val, logger).blockingGet());
    }

    @Override
    public Try<Void> delete(String key) {
        return Try.run(() -> memcachedClientDelegate.delete(key, logger).blockingAwait());
    }

    @Override
    public Try<Void> delete(Set<String> keys) {
        return Try.run(() -> memcachedClientDelegate.delete(keys, logger).blockingAwait());
    }
}
