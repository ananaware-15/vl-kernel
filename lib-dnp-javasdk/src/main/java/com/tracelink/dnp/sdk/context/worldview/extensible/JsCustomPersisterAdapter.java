package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.query.FilteringCriteria;
import com.tracelink.dnp.api.context.worldview.custompersister.query.TranslationMetadata;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleSearchResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleWriteResultImpl;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;

/**
 * JavaScript-backed {@link CustomPersister} implementation executed through
 * the application coordinator.
 */
public class JsCustomPersisterAdapter implements CustomPersister {
    private final ApplicationCoordinator coordinator;
    private final JavaScriptCustomPersisterEntity entity;
    private final ModuleContext moduleContext;

    public JsCustomPersisterAdapter(ModuleContext moduleContext,
                                    ApplicationCoordinator coordinator,
                                    String persisterPath) {
        this.coordinator = coordinator;
        this.entity = new JavaScriptCustomPersisterEntity(moduleContext, persisterPath);
        this.moduleContext = moduleContext;
    }

    /**
     * Executes the JavaScript custom persister getObject export.
     *
     * @param context the current request context
     * @param id the object identifier
     * @param readContext worldview read options
     * @return the read result from the JavaScript persister
     */
    @Override
    public Single<ReadResult> getObject(DnpContextRx context, String id, ReadContext readContext) {
        context.log().debug("Executing JavaScript custom persister getObject for module {} and type request id {}",
                moduleContext.getModuleName(), id);
        DnpContextJs jsContext = new DnpContextJs(context, moduleContext);
        return coordinator.executeEntity(entity, jsContext, 0L, "getObject", jsContext, id, readContext)
                .flatMap(json -> Json.decodeValue(json, ExtensibleReadResultImpl.class).toSingle())
                .map(ReadResult.class::cast);
    }

    /**
     * Executes the JavaScript custom persister putObject export.
     *
     * @param context the current request context
     * @param payload the serialized payload to persist
     * @param writeContext worldview write options
     * @return the write result from the JavaScript persister
     */
    @Override
    public Single<WriteResult> putObject(DnpContextRx context, String payload, WriteContext writeContext) {
        context.log().debug("Executing JavaScript custom persister putObject for module {}",
                moduleContext.getModuleName());
        DnpContextJs jsContext = new DnpContextJs(context, moduleContext);
        return coordinator.executeEntity(entity, jsContext, 0L, "putObject", jsContext, payload, writeContext)
                .flatMap(json -> Json.decodeValue(json, ExtensibleWriteResultImpl.class).toSingle())
                .map(WriteResult.class::cast);
    }

    /**
     * Executes the JavaScript custom persister search export.
     *
     * @param context the current request context
     * @param userQuery the user query details
     * @param translationMetadata translation metadata for the search
     * @param filteringCriteria filtering criteria for the search
     * @param readContext worldview read options
     * @return the search result from the JavaScript persister
     */
    @Override
    public Single<SearchResult> search(DnpContextRx context,
                                       Query userQuery,
                                       TranslationMetadata translationMetadata,
                                       FilteringCriteria filteringCriteria,
                                       ReadContext readContext) {
        context.log().debug("Executing JavaScript custom persister search for module {}",
                moduleContext.getModuleName());
        DnpContextJs jsContext = new DnpContextJs(context, moduleContext);
        return coordinator.executeEntity(entity, jsContext, 0L, "search", jsContext, userQuery,
                        translationMetadata, filteringCriteria, readContext)
                .flatMap(json -> Json.decodeValue(json, ExtensibleSearchResultImpl.class).toSingle())
                .map(SearchResult.class::cast);
    }
}
