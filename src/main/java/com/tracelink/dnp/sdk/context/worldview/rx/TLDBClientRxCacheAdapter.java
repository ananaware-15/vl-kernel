package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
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

    TLDBDataCacheConfig getTldbDataCacheConfig();

    Single<ReadResult> getWithLoader(String id,
                                     TLDBDataLoader loader,
                                     ContextLogger logger);

    Single<ReadResult> getWithLoader(Set<String> id,
                                     TLDBDataLoader loader,
                                     ContextLogger logger);

    Single<CacheInvalidator.Result> invalidateByKey(String id);

    Observable<CacheInvalidator.Result> invalidateByKeys(List<String> effectiveKeys);

    /**
     * Returns an Observable that, when subscribed to, will attempt to delete (invalidate)
     * the pks of the supplied entries
     *
     * @param entries the list of entries to invalidate
     * @return an Observable with the Result of invalidation
     */
    Observable<CacheInvalidator.Result> invalidateByEntries(
            List<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry> entries);
}
