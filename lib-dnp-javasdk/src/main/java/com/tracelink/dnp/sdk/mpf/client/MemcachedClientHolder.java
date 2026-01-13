/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.client;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

import java.util.NoSuchElementException;
import java.util.Optional;

/**
 * Object to hold Optional Rx and Non-Rx memcached client impls.
 */
public class MemcachedClientHolder {
    private MemcachedClientRx memcachedClientRx;
    private MemcachedClient memcachedClient;
    private final ContextLogger contextLogger;

    /**
     * Use context to instantiate holder. URL replacement will take place if context is non-null.
     *
     * @param context TLContext instance
     */
    public MemcachedClientHolder(TLContext context) {
        if (context instanceof DnpContextRx) {
            memcachedClientRx = ((DnpContextRx) context).worldview().memcached();
        } else if (context instanceof DnpContextJs) {
            memcachedClientRx = ((DnpContextJs) context).contextRx().worldview().memcached();
        } else if (context instanceof DnpContext) {
            memcachedClient = ((DnpContext) context).worldview().memcached();
        }
        contextLogger = context.log();
    }

    /**
     * Get the value associated with the given key from memcached.
     *
     * @param key the key whose associated value is to be returned
     * @return Single of Optional containing the value if found, else empty Optional
     */
    public Maybe<String> get(String key) {
        if (noClientExists()) {
            contextLogger.warn("No memcachedClient present when trying to get key: [{}]", key);
            return Maybe.empty();
        } else if (rxClientExists()) {
            return memcachedClientRx.get(key);
        } else {
            return memcachedClient.get(key).toMaybe()
                    .onErrorResumeNext(err -> {
                        if (err instanceof NoSuchElementException) {
                            return Maybe.empty();
                        }
                        return Maybe.error(err);
                    });
        }
    }

    /**
     * Set a key in memcached with the given value and expiration (in seconds)
     *
     * @param key   the key whose associated value is to be stored
     * @param expirationInSecs expiration of cache value (in seconds)
     * @param value cache value
     * @return Single of boolean indicating if set cache successfully or not.
     */
    public Single<Boolean> set(String key, int expirationInSecs, String value) {
        if (noClientExists()) {
            contextLogger.warn("No memcachedClient present when trying to set key: [{}]", key);
            return Single.just(false);
        } else if (rxClientExists()) {
            return memcachedClientRx.set(key, expirationInSecs, value);
        } else {
            return memcachedClient.set(key, expirationInSecs, value).toSingle();
        }
    }

    /**
     * Delete the value associated with the given key from memcached.
     *
     * @param key the key whose associated value is to be deleted
     * @return Completable indicating if the deletion was successful
     */
    public Completable delete(String key) {
        if (noClientExists()) {
            contextLogger.warn("No memcachedClient present when trying to delete key: [{}]", key);
            return Completable.complete();
        } else if (rxClientExists()) {
            return memcachedClientRx.delete(key);
        } else {
            return memcachedClient.delete(key).toCompletable();
        }
    }

    /**
     * Determine if the holder has a memcached client instance.
     *
     * @return true if an instance exists, else false
     */
    private boolean noClientExists() {
        return getMemcachedClientRx().isEmpty() && getMemcachedClient().isEmpty();
    }

    /**
     * Indicate if the RX memcached client is present
     *
     * @return true if client exists, else false
     */
    private boolean rxClientExists() {
        return getMemcachedClientRx().isPresent();
    }

    /**
     * Get the Optional MemcachedClientRx
     *
     * @return Optional of MemcachedClientRx
     */
    private Optional<MemcachedClientRx> getMemcachedClientRx() {
        return Optional.ofNullable(memcachedClientRx);
    }

    /**
     * Get the Optional MemcachedClient
     *
     * @return Optional of MemcachedClient
     */
    private Optional<MemcachedClient> getMemcachedClient() {
        return Optional.ofNullable(memcachedClient);
    }
}
