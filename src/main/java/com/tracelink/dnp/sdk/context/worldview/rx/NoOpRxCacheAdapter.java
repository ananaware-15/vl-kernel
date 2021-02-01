package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;
import java.util.Set;

/**
 * A no-op TLDBClientRxCacheAdapter implementation.
 * Satisfies the contract without touching the actual cache.
 */
public class NoOpRxCacheAdapter implements TLDBClientRxCacheAdapter {
    @Override
    public boolean isDataCacheEnabled() {
        return false;
    }

    @Override
    public Maybe<List<WorldviewReadResultEntryImpl>> getFromCache(Set<String> ids) {
        return Maybe.empty();
    }

    @Override
    public Single<WorldviewReadResultImpl> putToCache(WorldviewReadResultImpl readResult) {
        return Single.just(readResult);
    }

    @Override
    public Single<List<ReadResultEntry>> putToCache(List<ReadResultEntry> readResultEntries) {
        return Single.just(readResultEntries);
    }

    @Override
    public Observable<CacheInvalidator.Result> invalidateByKeys(List<String> ids) {
        return Observable.fromIterable(ids)
                         .flatMap(id -> Observable.just(CacheInvalidator.Result.newInstance(id)
                                                                               .setSuccess(true)));
    }

    @Override
    public Single<CacheInvalidator.Result> invalidateByKey(String id) {
        return Single.just(CacheInvalidator.Result.newInstance(id).setSuccess(true));
    }

    @Override
    public Observable<CacheInvalidator.Result> invalidateByEntries(
            List<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry> entries) {
        return Observable.fromIterable(entries)
                         .flatMap(id -> Observable.just(CacheInvalidator.Result.newInstance(id.primaryKey())
                                                                               .setSuccess(true)));
    }
}
