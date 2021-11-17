package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.wvcache.rx.datacache.DataCacheRxLoader;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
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
    public boolean isQueryCacheEnabled() {
        return false;
    }

    @Override
    public WvCacheConfig getWvCacheConfig() {
        return WvCacheConfig.builder()
                            .withEnableTLDBDataCache(false)
                            .withEnableTLDBQueryCache(false).build();
    }

    public Single<ReadResult> getWithLoader(String id,
                                            TLDBDataLoader loader,
                                            ContextLogger logger,
                                            com.tracelink.wv.common.model.context.ReadContext readContext) {
        return Single.error(new UnsupportedOperationException("getWithLoader not supported by NoOpRxCacheAdapter"));
    }

    @Override
    public Single<ReadResult> getWithLoader(Set<String> id, TLDBDataLoader loader, ContextLogger logger,
                                            com.tracelink.wv.common.model.context.ReadContext readContext) {
        return Single.error(new UnsupportedOperationException("getWithLoader not supported by NoOpRxCacheAdapter"));
    }

    @Override
    public Single<ReadResult> getQueryWithLoader(QueryCacheRequest queryCacheRequest,
                                                 QueryLoader loader,
                                                 ContextLogger logger) {
        return Single.error(new UnsupportedOperationException("NoOpRxCacheAdapter does not support getQueryWithLoad"));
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

}
