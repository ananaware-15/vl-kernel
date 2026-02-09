package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.networkadministration.gettracelinkidbycompanyresponsev1.NetworkAdministrationGetTracelinkIdByCompanyResponseV1;
import com.tracelink.dnp.pojos.networkadministration.gettracelinkidbycompanyv1.NetworkAdministrationGetTracelinkIdByCompanyV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ReadResultEntryCache;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * TLDB non-rx client. This client will be created for each event.
 */
public class TLDBClientImpl extends TLDBClientBase implements TLDBClient {

    private static final ContextLogger DEFAULT_LOGGER = DnpLoggerFactory.builder().createLogger(TLDBClientImpl.class);

    private final TLDBDelegator dbRx;
    private DnpContext dnpContext;
    private ModuleContext moduleContext;
    private TLAuthzTokenClient tokenClient;
    private boolean linking;
    private Set<String> linkingOff;
    private RedisClient redisClient;
    private WvFactGenerationConfig wvFactGenerationConfig;

    public TLDBClientImpl(TLDBDelegator dbRx) {
        this.dbRx = dbRx;
    }

    public TLDBClientImpl setContext(DnpContext dnpContext) {
        this.dnpContext = dnpContext;
        return this;
    }

    public TLDBClientImpl setModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public TLDBClientImpl setRedisClient(RedisClient redisClient) {
        this.redisClient = redisClient;
        return this;
    }

    public TLDBClientImpl setWvFactGenerationConfig(WvFactGenerationConfig wvFactGenerationConfig) {
        this.wvFactGenerationConfig = wvFactGenerationConfig;
        return this;
    }

    /**
     * init processor chain
     * @return TLDBClientImpl
     */
    public TLDBClientImpl initProcessorChain() {
        tlCustomizationCache = new TLCustomizationCache(dbRx.getVertx(), dnpContext.transport().events(),
                dbRx.getInternalDatabase().getSchemaManager());
        writeRequestProcessorChain = new WriteRequestProcessorChain(getContextLogger());
        tldbMetricRegistry = new TLDBMetricRegistry(TLDBClientImpl.class, moduleContext);
        return this;
    }

    /**
     * Set access control context.
     *
     * @param tokenClient - Auth token client
     * @param linking     - Linking on/off
     * @param linkingOff  - Linking off list
     * @return The current client, for chaining
     */
    public TLDBClientImpl setAccessControlContext(TLAuthzTokenClient tokenClient,
                                                  boolean linking,
                                                  Set<String> linkingOff) {
        this.tokenClient = tokenClient;
        this.linking = linking;
        this.linkingOff = linkingOff;
        return this;
    }

    /**
     * Blocking get for the single and convert the result to Try.
     *
     * @param single Single
     * @param <T> result type
     * @return Try for the blocking get result
     */
    private <T> Try<T> blockingTry(Single<T> single) {
        return ScheduledRxUtils.tryFromSingle(single)
                .mapException(this::handleException);
    }

    /**
     * This method will non-dnp exception to InternalServerErrorException.
     * TLDBClientRxImpl already handle tldb client exception to dnp exception.
     *
     * @param th exception
     * @return DnpException
     */
    private DnpException handleException(Throwable th) {
        if (th instanceof DnpException) {
            return (DnpException) th;
        } else {
            return new InternalServerErrorException("unexpected error.", th);
        }
    }

    @Override
    public Try<WriteResult> insertOne(String json, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        String modifiedJson = ProcessChainUtils.injectIdAndOwnerId(json, packContext.getOwnerId(),
                packContext.getContextLogger());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String,String> idToOperationMap = new HashMap<>();
        return blockingTry(getDataMapWithActonType(FactGenerator.Action.CREATE, List.of(modifiedJson))
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.insertOne(modifiedJson, packContext, primaryKeyContextualOwnerIdMap)));
    }

    @Override
    public Try<ReadResult> getOne(String key, ReadContext readContext) {
        return blockingTry(dbRx.getOne(key, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return blockingTry(dbRx.getOneAfterTransaction(key, dbTxId, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> getOneLatest(String key, ReadContext readContext) {
        return blockingTry(dbRx.getOneLatest(key, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> getById(String id, Set<String> schemaIds, ReadContext context) {
        return blockingTry(dbRx.getById(id, schemaIds, packContext(context)));
    }

    @Override
    public Try<ReadResult> getByIdAfterTransaction(String id,
                                                   Set<String> schemaIds,
                                                   long dbTxId,
                                                   ReadContext context) {
        return blockingTry(dbRx.getByIdAfterTransaction(id, schemaIds, dbTxId, packContext(context)));
    }

    @Override
    public Try<ReadResult> getByIdLatest(String id, Set<String> schemaIds, ReadContext context) {
        return blockingTry(dbRx.getByIdLatest(id, schemaIds, packContext(context)));
    }

    @Override
    public Try<WriteResult> saveOne(String json, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        String modifiedJson = ProcessChainUtils.injectIdAndOwnerId(json, packContext.getOwnerId(),
                packContext.getContextLogger());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String,String> idToOperationMap = new HashMap<>();
        return blockingTry(getDataMapWithActonType(FactGenerator.Action.UPDATE, List.of(modifiedJson))
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.saveOne(modifiedJson, packContext(writeContext), primaryKeyContextualOwnerIdMap,
                        idToOperationMap, new ReadResultEntryCache())));
    }

    @Override
    public Try<DeleteResult> deleteOne(String key, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String,String> idToOperationMap = new HashMap<>();
        return blockingTry(getDataMapWithActonType(FactGenerator.Action.DELETE, List.of(key))
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.deleteOne(key, packContext, primaryKeyContextualOwnerIdMap)));
    }

    @Override
    public Try<WriteResult> insertMany(List<String> jsons, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String,String> idToOperationMap = new HashMap<>();
        return blockingTry(getDataMapWithActonType(FactGenerator.Action.CREATE, modifiedJsons)
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.insertMany(modifiedJsons, packContext, primaryKeyContextualOwnerIdMap)));
    }

    @Override
    public Try<WriteResult> saveMany(List<String> jsons, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String,String> idToOperationMap = new HashMap<>();
        return blockingTry(getDataMapWithActonType(FactGenerator.Action.UPDATE, modifiedJsons)
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.saveMany(modifiedJsons, packContext, primaryKeyContextualOwnerIdMap,
                        new ReadResultEntryCache())));
    }

    @Override
    public Try<DeleteResult> deleteMany(List<String> keys, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String,String> idToOperationMap = new HashMap<>();
        return blockingTry(getDataMapWithActonType(FactGenerator.Action.DELETE, keys)
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.deleteMany(keys, packContext, primaryKeyContextualOwnerIdMap,
                        getMaxDeleteLimit())));
    }

    @Override
    public Try<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        WriteBatchImpl tldbWriteBatch = ProcessChainUtils.injectIdAndOwnerIdToBatch(batch, packContext.getOwnerId(),
                packContext.getContextLogger());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String,String> idToOperationMap = new HashMap<>();
        return blockingTry(
                Single.just(packContext)
                        .flatMap(map -> requestProcessorChain(tldbWriteBatch.getJsonMap(), packContext, dbRx,
                                primaryKeyContextualOwnerIdMap,idToOperationMap))
                        .flatMap(ctx -> dbRx.batchWrite(batch, packContext, primaryKeyContextualOwnerIdMap,
                                getMaxDeleteLimit(), new ReadResultEntryCache())));
    }

    @Override
    public Try<ReadResult> getMany(List<String> keys, ReadContext readContext) {
        return blockingTry(dbRx.getMany(keys, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return blockingTry(dbRx.getManyAfterTransaction(keys, dbTxId, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> getManyLatest(List<String> keys, ReadContext readContext) {
        return blockingTry(dbRx.getManyLatest(keys, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> scan(String lastScanKey, int pageSize, ReadContext readContext) {
        return blockingTry(dbRx.scan(lastScanKey, pageSize, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize, long dbTxId,
                                                ReadContext readContext) {
        return blockingTry(dbRx.scanAfterTransaction(lastScanKey, pageSize, dbTxId, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext readContext) {
        return blockingTry(dbRx.scanLatest(lastScanKey, pageSize, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> query(Query query, ReadContext readContext) {
        return blockingTry(dbRx.query(query, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return blockingTry(dbRx.queryAfterTransaction(query, dbTxId, packContext(readContext)));
    }

    @Override
    public Try<ReadResult> queryLatest(Query query, ReadContext readContext) {
        return blockingTry(dbRx.queryLatest(query, packContext(readContext)));
    }

    @Override
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl(this.getContextLogger());
    }

    @Override
    protected ContextLogger getContextLogger() {
        return dnpContext != null ? dnpContext.log() : DEFAULT_LOGGER;
    }

    @Override
    protected String getSolutionId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::solution)
                .map(SolutionClient::id)
                .orElse(null);
    }

    @Override
    protected String getUserId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::userId)
                .orElse(null);
    }

    @Override
    protected String getOwnerId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::ownerId)
                .orElse(null);
    }

    @Override
    protected String getContextualOwnerId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::contextualOwner)
                .orElse(null);
    }

    @Override
    protected String getProcessNetworkId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::processNetworkId)
                .orElse(null);
    }

    @Override
    protected String getServiceId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::serviceId)
                .orElse(null);
    }

    @Override
    protected Set<String> getProcessNetworkMemberships() {
        return Try.ofNullable(tokenClient)
                .map(client -> tokenClient.getProcessNetworkMembershipNetworkNodeIds(getProcessNetworkId()))
                .filter(Objects::nonNull)
                .orElse(Sets.newHashSet());
    }

    @Override
    protected String getAppName() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::appName)
                .orElse(null);
    }

    /**
     * Extracts the partner network node ID from the DNP context.
     * This method navigates through the optional DNP context hierarchy to retrieve
     * the partner network node ID from the event headers. If any part of the chain
     * is null or empty, it returns null.
     *
     * @return the partner network node ID if present in the context hierarchy, null otherwise
     */
    @Override
    protected String getPartnerNetworkNodeId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::partnerNetworkNodeId)
                .orElse(null);
    }

    /**
     * Extracts the businessObject from the DNP context.
     * This method navigates through the optional DNP context hierarchy to retrieve
     * the businessObject from the event headers. If any part of the chain
     * is null or empty, it returns null.
     *
     * @return the businessObject if present in the context hierarchy, null otherwise
     */
    @Override
    protected String getBusinessObject() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::businessObject)
                .orElse(null);
    }

    /**
     * Extracts the baseObjectType from the DNP context.
     * This method navigates through the optional DNP context hierarchy to retrieve
     * the baseObjectType from the event headers. If any part of the chain
     * is null or empty, it returns null.
     *
     * @return the baseObjectType if present in the context hierarchy, null otherwise
     */
    @Override
    protected String getBaseObjectType() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::baseObjectType)
                .orElse(null);
    }


    /**
     * Extracts the agendId from the DNP context.
     * This method navigates through the optional DNP context hierarchy to retrieve
     * the agendId from the event headers. If any part of the chain
     * is null or empty, it returns null.
     *
     * @return the agentId if present in the context hierarchy, null otherwise
     */
    @Override
    protected String getAgentId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContext::headers)
                .map(Headers::event)
                .map(EventHeaders::agentId)
                .orElse(null);
    }

    @Override
    protected Set<String> getRequesterMemberships() {
        return Try.ofNullable(tokenClient)
                .map(client -> tokenClient.getMembershipNetworkNodeId(getOwnerId(), getAppName()))
                .filter(Objects::nonNull)
                .orElse(Sets.newHashSet());
    }

    @Override
    protected boolean isLinking() {
        return linking;
    }

    @Override
    protected Set<String> getLinkingOff() {
        return linkingOff;
    }

    @Override
    protected ConfigurationClient getConfigurationClient() {
        return dnpContext != null ? dnpContext.configuration() : null;
    }

    @Override
    protected Single<Map<Triple<String, String, String>, TLCustomizationCache.Customization>>
                            getCustomization(String solutionId, List<Pair<String, String>> schemaIds,
                                             ContextLogger contextLogger) {
        return redisClient
            .init()
            .flatMap(client -> tlCustomizationCache.getCustomizationFromRedisWithSubType(solutionId, schemaIds,
                    client, contextLogger, true))
            .onErrorResumeNext(Single::error);
    }

    @Override
    protected Single<Map<String, TLROTSchemaInfoCache.ROTSchemaInfo>> getROTSchemaInfo(
            String solutionId, List<Pair<String, String>> schemaIdsAndSubTypes,
            Set<String> primaryObjectTypes, ContextLogger contextLogger) {
        // Log the unsupported operation
        contextLogger.warn("getROTSchemaInfo is not supported for no rx tldb client");

        // Return an empty map instead of throwing an error
        return Single.just(new HashMap<>());
    }

    @Override
    protected Single<PipelineRequestContextPack> sendFactMessageRequest(PipelineRequestContextPack contextPack) {
        if (wvFactGenerationConfig.isFactGenerationDisabled()) {
            return Single.just(contextPack);
        }
        return Observable.fromIterable(contextPack.getPipelineRequestContextList())
                .filter(context -> context.getDataMeshFactMessage() != null)
                .buffer(100)
                .concatMapSingle(pipelineRequestContextList ->
                        sendFactMessagesForBatch(pipelineRequestContextList, contextPack.getContextLogger())
                )
                .doOnComplete(() -> contextPack.getContextLogger().debug("DATA_MESH_PUBLISH: TLDBClientImpl: "
                        + "published all facts Successfully"))
                .doOnError(exception ->
                        contextPack.getContextLogger().error("DATA_MESH_PUBLISH: TLDBClientImpl:"
                                + " failed to publish facts", exception))
                .ignoreElements()
                .toSingleDefault(contextPack);
    }

    @Override
    protected Single<List<PipelineRequestContext>> sendFactMessagesForBatch(
            List<PipelineRequestContext> pipelineRequestContextList, ContextLogger contextLogger) {
        contextLogger.debug("DATA_MESH_PUBLISH: TLDBClientImpl: publish {} facts", pipelineRequestContextList.size());
        return Observable.fromIterable(pipelineRequestContextList)
                .flatMapCompletable(context -> {
                    String factId = context.getDataMeshFactMessage().getId();
                    String messageType = ProcessChainUtils.getDatameshFactMessageType(
                            dnpContext.transport().messages());
                    Try<Void> result = dnpContext.transport().messages()
                            .publishFact(messageType, context.getDataMeshFactMessage());
                    if (result.isSuccess()) {
                        tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum
                                .TOTAL_SUCCESS_FACT_MESSAGE).increment();
                        contextLogger.debug("DATA_MESH_PUBLISH: TLDBClientImpl: "
                                + "Successfully published fact message, factId: " + factId);
                        return Completable.complete();
                    } else {
                        tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum
                                .TOTAL_FAILED_FACT_MESSAGE).increment();
                        contextLogger.error("DATA_MESH_PUBLISH: TLDBClientImpl: "
                                        + "Failed to publish fact message, factId: " + factId,
                                result.getCause());
                        if (!wvFactGenerationConfig.skipFailingTxInCaseOfErrors()) {
                            return Completable.error(new BadRequestException("Failed to publish fact "
                                    + "message and hence failing the transaction", result.getCause()));
                        }
                        return Completable.complete();
                    }
                })
                .toSingleDefault(pipelineRequestContextList);
    }

    protected NetworkAdministrationGetTracelinkIdByCompanyResponseV1 getTLID(
            NetworkAdministrationGetTracelinkIdByCompanyV1 request) {
        return dnpContext.transport().events().send("network-administration:get-tracelink-id-by-company:v1",
                "network-administration",
                request,
                NetworkAdministrationGetTracelinkIdByCompanyResponseV1.class).orElseThrow(RuntimeException::new);
    }
}
