package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.sdk.context.worldview.BaseExtensibleClient;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleSearchResultImpl;
import io.reactivex.Maybe;
import io.reactivex.Single;

/**
 * Default reactive implementation of the extensible worldview client.
 */
public class ExtensibleClientRxImpl extends BaseExtensibleClient implements ExtensibleClientRx {
    private final DnpContextRx dnpContextRx;
    private String type = null;

    /**
     * Creates an extensible client.
     *
     * @param dnpContextRx the dnpContextRx
     * @param worldviewMetricRegistry the worldview metric registry
     * @param builder the extensible client builder
     */
    public ExtensibleClientRxImpl(
            DnpContextRx dnpContextRx,
            WorldviewMetricRegistry worldviewMetricRegistry,
            ExtensibleClientRxBuilder builder) {
        super(builder.getContextLogger(),
                builder.getDnpHeaderData(),
                builder.getClientSchemaManager(),
                builder.getWvAccessControls(),
                worldviewMetricRegistry,
                builder.getRedisClient(),
                builder.getSolutionClient(),
                dnpContextRx.transport().events());
        this.dnpContextRx = dnpContextRx;
        this.type = builder.getType();
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getType() {
        return type;
    }

    /**
     * Builds an extensible client from the supplied builder.
     *
     * @param builder the builder containing the client configuration
     * @return the constructed extensible client
     */
    public static ExtensibleClientRx build(ExtensibleClientRxBuilder builder) {
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ExtensibleClientRxImpl.class, builder.getModuleContext());
        return new ExtensibleClientRxImpl(builder.getDnpContextRx(), worldviewMetricRegistry, builder);
    }

    /**
     * Upserts a payload using the extensible client.
     *
     * @param payload the payload to persist
     * @param writeContext the write context to apply
     * @return a single containing the write result
     */
    @Override
    public Single<WriteResult> upsert(String payload, WriteContext writeContext) {
        contextLogger.info("ExtensibleClient upsert request called for type: {}", type);
        return upsertInternal(payload, writeContext);
    }

    /**
     * Searches through the extensible client.
     *
     * @param query the lucene query
     * @param readContext the read context to apply
     * @return a single containing the search result
     */
    @Override
    public Single<SearchResult> search(Query query, ReadContext readContext) {
        ExtensibleSearchResultImpl result = new ExtensibleSearchResultImpl();
        dnpContextRx.log().info("ExtensibleClient search request called  for type: " + type);
        return Single.just(result);
    }

    /**
     * Gets a document by identifier through the extensible client.
     *
     * @param id the identifier of the document to fetch
     * @param readContext the read context to apply
     * @return a single containing the read result
     */
    @Override
    public Single<ReadResult> get(String id, ReadContext readContext) {
        ExtensibleReadResultImpl result = new ExtensibleReadResultImpl();
        dnpContextRx.log().info("ExtensibleClient get request called  for type: " + type);
        return Single.just(result);
    }

}
