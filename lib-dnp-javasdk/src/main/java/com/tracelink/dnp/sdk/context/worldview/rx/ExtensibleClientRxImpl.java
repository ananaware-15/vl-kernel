package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.query.FilteringCriteria;
import com.tracelink.dnp.api.context.worldview.custompersister.query.TranslationMetadata;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseExtensibleClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.extensible.CustomPersisterRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import io.reactivex.Single;

import java.util.Collections;
import java.util.HashMap;
import java.util.Objects;

/**
 * Default reactive implementation of the extensible worldview client.
 */
public class ExtensibleClientRxImpl extends BaseExtensibleClient implements ExtensibleClientRx {
    private final String type;

    /**
     * Creates an extensible client.
     *
     * @param logger the logger used for debug tracing
     * @param dnpContextRx the dnpContextRx
     * @param persister the resolved custom persister
     * @param type the configured custom persister type
     * @param dnpHeaderData worldview header data for the current request
     * @param clientSchemaManager schema manager used by worldview base flow
     * @param wvAccessControls worldview access-control helper
     * @param worldviewMetricRegistry worldview metrics registry
     * @param redisClient redis client used by worldview base flow
     * @param solutionClient solution client for current solution context
     */
    public ExtensibleClientRxImpl(ContextLogger logger,
                                  DnpContextRx dnpContextRx,
                                  CustomPersister persister,
                                  String type,
                                  DnpHeaderData dnpHeaderData,
                                  ClientSchemaManager clientSchemaManager,
                                  WvAccessControls wvAccessControls,
                                  WorldviewMetricRegistry worldviewMetricRegistry,
                                  RedisClient redisClient,
                                  SolutionClient solutionClient) {
        super(logger,
                dnpHeaderData,
                clientSchemaManager,
                wvAccessControls,
                worldviewMetricRegistry,
                redisClient,
                solutionClient,
                dnpContextRx.transport() != null ? dnpContextRx.transport().events() : null);
        this.dnpContextRx = Objects.requireNonNull(dnpContextRx, "dnpContextRx cannot be null");
        this.persister = Objects.requireNonNull(persister, "customPersister cannot be null");
        this.type = type;
        contextLogger.debug("Created ExtensibleClientRxImpl for type {}", type);
    }

    /**
     * Returns the custom persister type currently associated with the client.
     *
     * @return the configured custom persister type
     */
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
        CustomPersisterRegistry registry =
                ModuleCollection.getItem(builder.getModuleContext(), CustomPersisterRegistry.class);

        if (registry == null) {
            throw new IllegalStateException("CustomPersisterRegistry is not initialized for module: "
                    + builder.getModuleContext().getModuleName());
        }

        CustomPersister persister = registry.getRequired(builder.getType());
        if (persister == null) {
            throw new IllegalArgumentException("No custom persister registered for type: " + builder.getType());
        }
        builder.getContextLogger().debug("Building ExtensibleClientRxImpl for module {} and type {}",
                builder.getModuleContext().getModuleName(), builder.getType());
        return new ExtensibleClientRxImpl(
                builder.getContextLogger(),
                builder.getDnpContextRx(),
                persister,
                builder.getType(),
                builder.getDnpHeaderData(),
                builder.getClientSchemaManager(),
                builder.getWvAccessControls(),
                new WorldviewMetricRegistry(ExtensibleClientRxImpl.class, builder.getModuleContext()),
                builder.getRedisClient(),
                builder.getSolutionClient()
        );
    }

    /**
     * Creates a translation metadata snapshot for the current request.
     *
     * @return translation metadata snapshot
     */
    private TranslationMetadata buildTranslationMetadata() {
        return new TranslationMetadata(new HashMap<>());
    }

    /**
     * Creates a filtering criteria snapshot for the current request.
     *
     * @return filtering criteria snapshot
     */
    private FilteringCriteria buildFilteringCriteria() {
        return new FilteringCriteria(new HashMap<>());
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
        contextLogger.debug("ExtensibleClient upsert request received for type {}", type);
        try {
            return upsertInternal(payload, writeContext, true);
        } catch (BadRequestException e) {
            throw new RuntimeException(e);
        }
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
        contextLogger.debug("ExtensibleClient search request received for type {}", type);
        return persister.search(dnpContextRx,
                        query,
                        buildTranslationMetadata(),
                        buildFilteringCriteria(),
                        readContext)
                .map(SearchResult.class::cast);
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
        contextLogger.debug("ExtensibleClient get request received for type {} and id {}", type, id);
        return persister.getObject(dnpContextRx, id, readContext);
    }

}
