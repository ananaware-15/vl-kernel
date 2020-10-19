package com.tracelink.dnp.sdk.context.worldview.js.cache;

import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.js.JsJava;
import io.reactivex.Completable;
import io.reactivex.Single;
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

    public Value get(String var1) {
        Single<String> result = this.memcachedClientRx.get(var1);
        return this.jsJava.toPromiseString(result);
    }

    public Value get(Set<String> var1) {
        Single<Map<String, String>> result = this.memcachedClientRx.get(var1);
        return this.jsJava.toPromiseJson(result);
    }

    public Value set(String var1, String var2) {
        Single<Boolean> result = this.memcachedClientRx.set(var1, var2);
        return this.jsJava.toPromiseBoolean(result);
    }

    public Value delete(String var1) {
        Completable result = this.memcachedClientRx.delete(var1);
        return this.jsJava.toCompletable(result);
    }

    public Value delete(Set<String> var1) {
        Completable result = this.memcachedClientRx.delete(var1);
        return this.jsJava.toCompletable(result);
    }
}
