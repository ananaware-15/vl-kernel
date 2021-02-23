package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryCacheResult;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

public class MemcachedClientRxImpl implements MemcachedClientRx {
    MemcachedClientDelegate memcachedClientDelegate;
    ContextLogger logger;

    /**
     * private constructor. See getMemcacheClientRx method
     *
     * @param memcachedClientDelegate the memcachedClientDelegate
     * @param logger the logger
     */
    private MemcachedClientRxImpl(MemcachedClientDelegate memcachedClientDelegate, ContextLogger logger) {
        this.memcachedClientDelegate = memcachedClientDelegate;
        this.logger = logger;
    }

    /**
     * creates a new MemcachedClientRxImpl
     *
     * @param delegate The memcachedClientDelegate
     * @param logger the contextLogger
     * @return an instance of MemcachedClientRx
     */
    public static MemcachedClientRxImpl getMemcacheClientRx(MemcachedClientDelegate delegate, ContextLogger logger) {
        return new MemcachedClientRxImpl(delegate, logger);
    }


    public Single<Map<String,String>> getWithLoader(Set<String> keys, DataLoader loader, ContextLogger logger) {
        return memcachedClientDelegate.getWithLoad(keys, loader, logger);
    }


    public Single<QueryCacheResult> getQueryWithLoader(QueryCacheRequest queryCacheRequest,
                                                       QueryLoader loader,
                                                       ContextLogger logger) {
        return memcachedClientDelegate.getQueryWithLoad(queryCacheRequest, loader, logger);
    }

    @Override
    public Single<String> get(String key) {
        return memcachedClientDelegate.get(key, logger);
    }
    
    @Override
    public Single<Map<String, String>> get(Set<String> keys) {
        return memcachedClientDelegate.get(keys, logger);
    }

    @Override
    public Single<Boolean> set(String key, String val) {
        return memcachedClientDelegate.set(key, val, logger);
    }

    @Override
    public Completable delete(String key) {
        return memcachedClientDelegate.delete(key, logger);
    }

    @Override
    public Completable delete(Set<String> keys) {
        return memcachedClientDelegate.delete(keys, logger);
    }
}
