package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Map;
import java.util.Set;

/**
 * A non-rx wrapper around the supplied MemcachedClientRx impl
 */
public class MemcachedClientImpl implements MemcachedClient {
    MemcachedClientRx memcachedClientRx;

    public MemcachedClientRx getRx() {
        return memcachedClientRx;
    }

    private MemcachedClientImpl(MemcachedClientRx memcachedClientRx) {
        this.memcachedClientRx = memcachedClientRx;
    }

    /**
     * creates a new MemcachedClientImpl that delegates all calls
     * to a MemcachedClientRxImpl with blockingGet() to un-async them.
     *
     * @param delegate an instance of MemcachedClientDelegate
     * @param logger an instance of the ContextLogger
     * @return an instance of MemcachedClientImpl, backed by an instance of MemcachedClientRxImpl
     */
    public static MemcachedClientImpl getMemcacheClient(MemcachedClientDelegate delegate,
                                                        ContextLogger logger) {
        return new MemcachedClientImpl(MemcachedClientRxImpl.getMemcacheClientRx(delegate, logger));
    }

    @Override
    public Try<String> get(String key) {
        return Try.of(() -> memcachedClientRx.get(key).blockingGet());
    }

    @Override
    public Try<Map<String, String>> get(Set<String> keys) {
        return Try.of(() -> memcachedClientRx.get(keys).blockingGet());
    }

    @Override
    public Try<Boolean> set(String key, String val) {
        return Try.of(() -> memcachedClientRx.set(key, val).blockingGet());
    }

    @Override
    public Try<Void> delete(String key) {
        return Try.run(() -> memcachedClientRx.delete(key).blockingAwait());
    }

    @Override
    public Try<Void> delete(Set<String> keys) {
        return Try.run(() -> memcachedClientRx.delete(keys).blockingAwait());
    }
}
