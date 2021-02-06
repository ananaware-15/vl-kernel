package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.wvcache.rx.datacache.DataCacheRxLoader;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;
import java.util.Map;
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
    public TLDBDataCacheConfig getTldbDataCacheConfig() {
        return TLDBDataCacheConfig.builder().withEnableTLDBDataCache(false).build();
    }

    public Single<ReadResult> getWithLoader(String id,
                                            TLDBDataLoader loader,
                                            ContextLogger logger) {
        return Single.error(new UnsupportedOperationException("getWithLoader not supported by NoOpRxCacheAdapter"));
    }

    @Override
    public Single<ReadResult> getWithLoader(Set<String> id, TLDBDataLoader loader, ContextLogger logger) {
        return Single.error(new UnsupportedOperationException("getWithLoader not supported by NoOpRxCacheAdapter"));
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
