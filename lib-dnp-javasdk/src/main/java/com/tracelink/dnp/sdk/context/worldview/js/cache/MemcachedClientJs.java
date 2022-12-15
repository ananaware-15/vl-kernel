package com.tracelink.dnp.sdk.context.worldview.js.cache;

import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;
import java.util.Set;

/**
 * The Memcached javascript client.
 */
public class MemcachedClientJs {

    private final MemcachedClientRx memcachedClientRx;
    private final JsJava jsJava;

    /**
     * Initializes the Memcached javascript client.
     * @param memcachedClientRx - The Rx Memcached client.
     * @param jsJava - The javascript promise transformer.
     */
    public MemcachedClientJs(MemcachedClientRx memcachedClientRx, JsJava jsJava) {
        this.memcachedClientRx = memcachedClientRx;
        this.jsJava = jsJava;
    }

    /**
     * Gets one value from memcached.
     * @param key - The key.
     * @return - The cached value.
     */
    @JsFunction(description = "Gets one value from memcached.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "key",
                            description = "The key."
                    )
            },
            returnType = @JsReturnType(type = JsPromise.class,
                    genericType = String.class,
                    description = "The cached value. If cache record is not found, empty string is returned"))
    @HostAccess.Export
    public Value get(String key) {
        Single<String> result = this.memcachedClientRx.get(key)
                .defaultIfEmpty("")
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return this.jsJava.toPromiseString(result);
    }

    /**
     * Gets key pair value from memcached based on collection of keys.
     * @param keys - The keys.
     * @return - The cached value.
     */
    @JsFunction(description = "Gets key pair value from memcached based on collection of keys.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "The keys to get from cache."
                    )
            },
            returnType = @JsReturnType(
                    type = JsPromise.class,
                    genericType = String.class,
                    description = "The cached value."))
    @HostAccess.Export
    public Value get(Set<String> keys) {
        Single<Map<String, String>> result = this.memcachedClientRx.get(keys);
        return this.jsJava.toPromiseJson(result);
    }

    /**
     * Sets the key's value in the cache.
     * @param key - The key.
     * @param expirationInSeconds cache expiry time
     * @param value - The value.
     * @return - The cache operation result.
     */
    @JsFunction(description = "Sets the key's value in the cache.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "key",
                            description = "The key."
                    ),
                    @JsParameter(
                            type = Integer.class,
                            name = "expirationInSeconds",
                            description = "Expiration time in seconds for the key."
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The value."
                    )
            },
            returnType = @JsReturnType(
                    type = JsPromise.class,
                    genericType = String.class,
                    description = "The cache operation result."))
    @HostAccess.Export
    public Value set(String key, Integer expirationInSeconds, String value) {
        Single<Boolean> result = this.memcachedClientRx.set(key, expirationInSeconds, value);
        return this.jsJava.toPromiseBoolean(result);
    }

    /**
     * Delete the key value pair from the cache.
     * @param key - The key.
     * @return - The cache operation result.
     */
    @JsFunction(description = "Delete the key value pair from the cache.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "key",
                            description = "The key."
                    )
            },
            returnType = @JsReturnType(
                    type = String.class,
                    description = "The cache operation result."))
    @HostAccess.Export
    public Value delete(String key) {
        Completable result = this.memcachedClientRx.delete(key);
        return this.jsJava.toCompletable(result);
    }

    /**
     * Delete collection of key value pairs from the cache.
     * @param keys - The keys.
     * @return - The cache operation result.
     */
    @JsFunction(description = "Delete collection of key value pairs from the cache.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "The keys to delete from the cache."
                    )
            },
            returnType = @JsReturnType(
                    type = String.class,
                    description = "The cache operation result."))
    @HostAccess.Export
    public Value delete(Set<String> keys) {
        Completable result = this.memcachedClientRx.delete(keys);
        return this.jsJava.toCompletable(result);
    }
}
