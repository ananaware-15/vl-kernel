package com.tracelink.dnp.api.context.worldview.custompersister;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.query.FilteringCriteria;
import com.tracelink.dnp.api.context.worldview.custompersister.query.TranslationMetadata;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import io.reactivex.Single;

/**
 * Runtime contract for custom worldview persisters implemented by Java classes
 * or adapted from JavaScript modules.
 */
public interface CustomPersister {
    /**
     * Fetches an object from the backing custom persister.
     *
     * @param context the current request context
     * @param id the object identifier
     * @param readContext worldview read options
     * @return the read result
     */
    Single<ReadResult> getObject(DnpContextRx context, String id, ReadContext readContext);

    /**
     * Stores or updates an object in the backing custom persister.
     *
     * @param context the current request context
     * @param payload the serialized payload to write
     * @param writeContext worldview write options
     * @return the write result
     */
    Single<WriteResult> putObject(DnpContextRx context, String payload, WriteContext writeContext);

    /**
     * Searches objects in the backing custom persister.
     *
     * @param context the current request context
     * @param userQuery the user query details
     * @param translationMetadata translation metadata for the search
     * @param filteringCriteria filtering criteria for the search
     * @param readContext worldview read options
     * @return the search result
     */
    Single<SearchResult> search(DnpContextRx context,
                                Query userQuery,
                                TranslationMetadata translationMetadata,
                                FilteringCriteria filteringCriteria,
                                ReadContext readContext);
}
