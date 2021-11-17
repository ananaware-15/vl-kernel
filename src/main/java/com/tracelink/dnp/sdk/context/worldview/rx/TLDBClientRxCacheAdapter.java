package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;
import java.util.Set;

public interface TLDBClientRxCacheAdapter {
    static TLDBClientRxCacheAdapterImpl.Builder builder() {
        return new TLDBClientRxCacheAdapterImpl.Builder();
    }

    /**
     * true only if tldb datacache is enabled.
     * @return true only if enabled
     */
    boolean isDataCacheEnabled();

    /**
     * true only if tldb querycache is enabled.
     * @return true only if enabled
     */
    boolean isQueryCacheEnabled();

    WvCacheConfig getWvCacheConfig();

    Single<ReadResult> getWithLoader(String id,
                                     TLDBDataLoader loader,
                                     ContextLogger logger,
                                     com.tracelink.wv.common.model.context.ReadContext readContext);

    Single<ReadResult> getWithLoader(Set<String> id,
                                     TLDBDataLoader loader,
                                     ContextLogger logger,
                                     com.tracelink.wv.common.model.context.ReadContext readContext);

    Single<ReadResult> getQueryWithLoader(QueryCacheRequest queryCacheRequest,
                                          QueryLoader loader,
                                          ContextLogger logger);

    Single<CacheInvalidator.Result> invalidateByKey(String id);

    Observable<CacheInvalidator.Result> invalidateByKeys(List<String> effectiveKeys);

}
