package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;

public class NoOpCacheInvalidator extends CacheInvalidator {

    private ContextLogger logger;

    private NoOpCacheInvalidator(ContextLogger logger) {
        super(logger);
        this.logger = logger;
    }

    public static NoOpCacheInvalidator newInstance(ContextLogger logger) {
        return new NoOpCacheInvalidator(logger);
    }

    public Single<Result> invalidateOne(MemcachedClientRx memcachedClient, String key) {
        // DO NOTHING
        return Single.just(Result.EMPTY);
    }

    public Observable<Result> invalidateMany(MemcachedClientRx memcachedClientRx, List<String> effectiveKeys) {
        // DO NOTHING
        return Observable.just(Result.EMPTY);
    }
}
