/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.memcached;

import com.google.auto.service.AutoService;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClient;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientProvider;
import io.reactivex.Single;

import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;

/**
 * Client provider implementation for TLMemcachedClient
 *
 * @author Alex Stucki created on 13FEB2026
 */
@AutoService(TLMemcachedClientProvider.class)
public class TLMemcachedProviderImpl implements TLMemcachedClientProvider {

    private static final ConcurrentMap<TLMemcachedClientConfig, TLMemcachedClientHolder> CLIENT_MAP =
            Maps.newConcurrentMap();

    @Override
    public Single<TLMemcachedClient> getClient(TLMemcachedClientConfig config) {
        return Single.fromCallable(() -> CLIENT_MAP.computeIfAbsent(config, this::createClient))
                .flatMap(TLMemcachedClientHolder::getTLMemcachedClient);
    }

    private TLMemcachedClientHolder createClient(TLMemcachedClientConfig config) {

        TLMemcachedClientImpl tlMemcachedClientImpl = new TLMemcachedClientImpl(config);
        return new TLMemcachedClientHolder(tlMemcachedClientImpl, tlMemcachedClientImpl::init);
    }

    /**
     * Client holder for TLMemcachedClient.
     */
    static class TLMemcachedClientHolder {
        private final TLMemcachedClient tlMemcachedClient;
        private final Supplier<Single<TLMemcachedClientImpl>> rxInit;
        private boolean isInitialized = false;

        TLMemcachedClientHolder(TLMemcachedClient client, Supplier<Single<TLMemcachedClientImpl>> initCallback) {
            this.tlMemcachedClient = client;
            this.rxInit = initCallback;
        }

        /**
         * Get the TLMemcachedClient instance. Initialize it if necessary.
         *
         * @return Single of the TLMemcachedClient
         */
        Single<TLMemcachedClient> getTLMemcachedClient() {
            if (!isInitialized) {
                synchronized (tlMemcachedClient) {
                    if (!isInitialized) {
                        return rxInit.get()
                                .doOnSuccess(ign -> isInitialized = true)
                                .map(ign -> tlMemcachedClient);
                    }
                }
            }

            return Single.just(tlMemcachedClient);
        }
    }
}
