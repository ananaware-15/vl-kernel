package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientBase;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;
import com.tracelink.wv.utils.util.schema.SchemaUtils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;

/**
 * TLDB rx client. This client will be created for each event.
 */
public class TLDBClientRxImpl extends TLDBClientBase implements TLDBClientRx {

    private static final ContextLogger DEFAULT_LOGGER = DnpLoggerFactory.builder().createLogger(TLDBClientRxImpl.class);
    private static final String DOCUMENT_NOT_FOUND = "Document not found: ";

    private final TLDBDelegator dbRx;
    private DnpContextRx dnpContext;
    private TLAuthzTokenClient tokenClient;
    private boolean linking;
    private Set<String> linkingOff;
    private RedisClient redisClient;
    private WvFactGenerationConfig wvFactGenerationConfig;

    public TLDBClientRxImpl(TLDBDelegator dbRx) {
        this.dbRx = dbRx;
    }

    public TLDBClientRxImpl setContext(DnpContextRx dnpContext) {
        this.dnpContext = dnpContext;
        return this;
    }

    public TLDBClientRxImpl setModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public TLDBClientRxImpl setRedisClient(RedisClient redisClient) {
        this.redisClient = redisClient;
        return this;
    }

    public TLDBClientRxImpl setWvFactGenerationConfig(WvFactGenerationConfig wvFactGenerationConfig) {
        this.wvFactGenerationConfig = wvFactGenerationConfig;
        return this;
    }

    /**
     * init processor chain
     * @return TLDBClientImpl
     */
    public TLDBClientRxImpl initProcessorChain() {
        tlCustomizationCache = new TLCustomizationCache(dnpContext.transport().events());
        tlrotSchemaInfoCache = new TLROTSchemaInfoCache(getContextLogger());
        writeRequestProcessorChain = new WriteRequestProcessorChain(getContextLogger());
        tldbMetricRegistry = new TLDBMetricRegistry(TLDBClientRxImpl.class, moduleContext);
        return this;
    }

    /**
     * Check the config to see if workflowEnabled parameter is set.
     * Defaults to true.
     * @return boolean workflowEnabled
     */
    private boolean isworkflowEnabledRemote() {
        return dnpContext.configuration().getValue("workflowEnabled", true, Boolean.class);
    }

    /**
     * Disables workflow is running locally,
     * unless workflow is enabled in the run configurations.
     * @return false if not bypassing workflow
     */
    private boolean bypassWorkflow() {
        return PropertiesUtils.isLocal() ? !PropertiesUtils.workflowEnabledLocal() :
                !isworkflowEnabledRemote();
    }

    /**
     * Set access control context.
     *
     * @param tokenClient - Auth token client
     * @param linking     - Linking on/off
     * @param linkingOff  - Linking off list
     * @return The current client, for chaining
     */
    public TLDBClientRxImpl setAccessControlContext(TLAuthzTokenClient tokenClient,
                                                    boolean linking,
                                                    Set<String> linkingOff) {
        this.tokenClient = tokenClient;
        this.linking = linking;
        this.linkingOff = linkingOff;
        return this;
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext writeContext) {

        return wrapInMetricsSingle(insertOneInternal(json, writeContext, bypassWorkflow()),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_ONE_REQUEST);
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext writeContext, boolean bypassWorkflow) {

        return wrapInMetricsSingle(insertOneInternal(json, writeContext, bypassWorkflow),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_ONE_REQUEST);
    }

    private Single<WriteResult> insertOneInternal(String json, WriteContext writeContext, boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        CommonConditionV1 condition = new CommonConditionV1();
        String modifiedJson = ProcessChainUtils.injectIdAndOwnerId(json, packContext.getOwnerId(),
                packContext.getContextLogger());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        AtomicReference<String> subWorkflowId = new AtomicReference<>("");
        WorkflowData workflowData = new WorkflowData();

        return JsonObject.fromJson(modifiedJson)
                .toSingle()
                .flatMap(objType -> WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(
                        dnpContext, objType, redisClient, bypassWorkflow))
                .flatMap(subWorkflowVersionOwner -> {
                    condition.getAdditionalProperties().put(ROUTE_OWNER_ID, subWorkflowVersionOwner.getRight());
                    subWorkflowId.set(subWorkflowVersionOwner.getLeft());
                    return WorldviewWorkflowHelper.beginTransition(modifiedJson, dnpContext,
                            bypassWorkflow, condition, redisClient, Pair.of(
                                    subWorkflowVersionOwner.getLeft(), subWorkflowVersionOwner.getMiddle()),
                            workflowData);
                })
                .flatMap(writeJson -> {
                    return getDataMapWithActonType(FactGenerator.Action.CREATE, List.of(writeJson))
                            .flatMap(map -> requestProcessorChain(map, packContext, dbRx,
                                    primaryKeyContextualOwnerIdMap))
                            .flatMap(ctx -> dbRx.insertOne(writeJson, packContext, primaryKeyContextualOwnerIdMap));
                })
                .flatMap(result -> {
                    WorkflowTLDBAdapter workflowTLDBAdapter = createWorkflowWorldviewAdapter();
                    workflowTLDBAdapter.setData(result.documents());
                    return JsonObject.fromJson(modifiedJson)
                            .toSingle()
                            .map(objType -> WorldviewWorkflowHelper.getObjectTypeFromJson(dnpContext, objType))
                            .flatMap(subWorkflowObjectType ->
                                    WorldviewWorkflowHelper.processTransition(condition, bypassWorkflow,
                                            dnpContext,
                                            workflowTLDBAdapter, redisClient, subWorkflowObjectType, workflowData))
                            .map(pair -> result);
                });
    }

    @Override
    public Single<ReadResult> getOne(String key, ReadContext readContext) {
        tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE).increment();
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_TIME)
                .record(() -> dbRx.getOne(key, packContext(readContext)));
    }

    @Override
    public Single<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return dbRx.getOneAfterTransaction(key, dbTxId, packContext(readContext));
    }

    @Override
    public Single<ReadResult> getOneLatest(String key, ReadContext readContext) {
        return dbRx.getOneLatest(key, packContext(readContext));
    }

    @Override
    public Single<ReadResult> getById(String id, Set<String> schemaIds, ReadContext context) {
        return dbRx.getById(id, schemaIds, packContext(context));
    }

    @Override
    public Single<WriteResult> saveOne(String json, WriteContext writeContext) {
        return wrapInMetricsSingle(saveOne(json, writeContext, bypassWorkflow()),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_ONE_REQUEST);
    }

    public Single<WriteResult> saveOne(String json, WriteContext writeContext, boolean bypassWorkflow) {
        return wrapInMetricsSingle(saveOneInternal(json, writeContext, bypassWorkflow),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_ONE_REQUEST);
    }

    private Single<WriteResult> saveOneInternal(String json, WriteContext writeContext, boolean bypassWorkflow) {
        CommonConditionV1 condition = new CommonConditionV1();
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        String modifiedJson = ProcessChainUtils.injectIdAndOwnerId(json, packContext.getOwnerId(),
                packContext.getContextLogger());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        AtomicReference<String> subWorkflowId = new AtomicReference<>("");
        WorkflowData workflowData = new WorkflowData();

        return JsonObject.fromJson(modifiedJson).toSingle()
                .flatMapCompletable(jsonObject -> WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(dnpContext,
                                jsonObject, redisClient, bypassWorkflow)
                        .flatMapCompletable(subworkflowVersionOwner -> {
                            condition.getAdditionalProperties().put(ROUTE_OWNER_ID, subworkflowVersionOwner.getRight());
                            subWorkflowId.set(subworkflowVersionOwner.getLeft());
                            return WorldviewWorkflowHelper.processWorkflow(jsonObject, dnpContext, bypassWorkflow,
                                    condition, this.createWorkflowWorldviewAdapter(), redisClient,
                                    WorldviewWorkflowHelper.getPrimaryKey(jsonObject),
                                    Pair.of(subworkflowVersionOwner.getLeft(), subworkflowVersionOwner.getMiddle()),
                                    workflowData);
                        }))
                .andThen(getDataMapWithActonType(FactGenerator.Action.UPDATE, List.of(modifiedJson))
                        .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap))
                        .flatMap(ctx -> dbRx.saveOne(modifiedJson, packContext, primaryKeyContextualOwnerIdMap))
                        .flatMap(result -> {
                            WorkflowTLDBAdapter workflowTLDBAdapter = createWorkflowWorldviewAdapter();
                            workflowTLDBAdapter.setData(result.documents());
                            return JsonObject.fromJson(modifiedJson)
                                    .toSingle()
                                    .map(objType -> WorldviewWorkflowHelper.getObjectTypeFromJson(dnpContext, objType))
                                    .flatMap(subWorkflowObjectType -> WorldviewWorkflowHelper
                                            .processTransition(condition, bypassWorkflow, dnpContext,
                                                    workflowTLDBAdapter, redisClient, subWorkflowObjectType,
                                                    workflowData))
                                    .map(pair -> result);
                        }));
    }

    /**
     * Internal read method.
     *
     * @param primaryKey  Key of the object
     * @param readContext Context for TLDB
     * @return read result
     */
    protected Single<String> readObject(String primaryKey, ReadContext readContext) {
        return getOne(primaryKey, readContext)
                .map(readResult -> readResult.documents().stream().findFirst())
                .map(Optional::get)
                .map(ReadResultEntry::payload)
                .map(Optional::get)
                .onErrorResumeNext(ex -> Single.just(DOCUMENT_NOT_FOUND + primaryKey));
    }

    @Override
    public Single<ReadResult> getByIdAfterTransaction(String id,
                                                      Set<String> schemaIds,
                                                      long dbTxId,
                                                      ReadContext context) {
        return dbRx.getByIdAfterTransaction(id, schemaIds, dbTxId, packContext(context));
    }

    @Override
    public Single<ReadResult> getByIdLatest(String id, Set<String> schemaIds, ReadContext context) {
        return dbRx.getByIdLatest(id, schemaIds, packContext(context));
    }

    @Override
    public Single<DeleteResult> deleteOne(String key, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();

        return getDataMapWithActonType(FactGenerator.Action.DELETE, List.of(key))
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap))
                .flatMap(ctx -> dbRx.deleteOne(key, packContext, primaryKeyContextualOwnerIdMap));
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext writeContext) {

        return wrapInMetricsSingle(insertMany(jsons, writeContext, bypassWorkflow()),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_MANY_REQUEST);
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext writeContext, boolean bypassWorkflow) {

        return wrapInMetricsSingle(insertManyInternal(jsons, writeContext, bypassWorkflow),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_MANY_REQUEST);
    }

    private Single<WriteResult> insertManyInternal(List<String> jsons, WriteContext writeContext,
                                                   boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        WorldviewWorkflowHelper.BulkOperationHelper bulkOperationHelper =
                new WorldviewWorkflowHelper.BulkOperationHelper(modifiedJsons, bypassWorkflow,
                        Collections.synchronizedList(new ArrayList<>()),
                        Collections.synchronizedList(new ArrayList<>()), redisClient,
                        new HashMap<>());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();

        return WorldviewWorkflowHelper
                .beginMultipleTransitions(dnpContext, bulkOperationHelper)
                .flatMap(writeJson -> getDataMapWithActonType(FactGenerator.Action.CREATE, writeJson)
                        .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap))
                        .flatMap(ctx -> dbRx.insertMany(writeJson, packContext, primaryKeyContextualOwnerIdMap)))
                .flatMap(result -> {
                    WorkflowTLDBAdapter workflowTLDBAdapter = createWorkflowWorldviewAdapter();
                    workflowTLDBAdapter.setData(result.documents());
                    return WorldviewWorkflowHelper
                            .processMultipleTransitions(dnpContext, workflowTLDBAdapter, bulkOperationHelper)
                            .map(writeResultEntryList -> result);
                });
    }

    @Override
    public Single<WriteResult> saveMany(List<String> jsons, WriteContext writeContext) {
        return wrapInMetricsSingle(saveManyInternal(jsons, writeContext, bypassWorkflow()),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_MANY_REQUEST);
    }

    @Override
    public Single<WriteResult> saveMany(List<String> jsons, WriteContext writeContext, boolean bypassWorkflow) {
        return wrapInMetricsSingle(saveManyInternal(jsons, writeContext, bypassWorkflow),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_MANY_REQUEST);
    }

    private Single<WriteResult> saveManyInternal(List<String> jsons, WriteContext writeContext,
                                                 boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        WorldviewWorkflowHelper.BulkOperationHelper bulkOperationHelper =
                new WorldviewWorkflowHelper.BulkOperationHelper(modifiedJsons, bypassWorkflow,
                        Collections.synchronizedList(new ArrayList<>()), redisClient, new HashMap<>())
                        .withTldbClient(this);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();

        return WorldviewWorkflowHelper.bulkProcessWorkflow(dnpContext, bulkOperationHelper)
                .andThen(getDataMapWithActonType(FactGenerator.Action.UPDATE, modifiedJsons))
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap))
                .flatMap(ctx -> dbRx.saveMany(modifiedJsons, packContext, primaryKeyContextualOwnerIdMap))
                .flatMap(result -> {
                    WorkflowTLDBAdapter workflowTLDBAdapter = createWorkflowWorldviewAdapter();
                    workflowTLDBAdapter.setData(result.documents());
                    return WorldviewWorkflowHelper.processMultipleTransitions(dnpContext, workflowTLDBAdapter,
                                    bulkOperationHelper)
                            .map(writeResultEntryList -> result);
                });
    }

    @Override
    public Single<DeleteResult> deleteMany(List<String> keys, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        return getDataMapWithActonType(FactGenerator.Action.DELETE, keys)
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap))
                .flatMap(ctx -> dbRx.deleteMany(keys, packContext, primaryKeyContextualOwnerIdMap));
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext) {
        return wrapInMetricsSingle(batchWriteInternal(batch, writeContext, bypassWorkflow()),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_BATCH_WRITE_REQUEST);
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext, boolean bypassWorkflow) {
        return wrapInMetricsSingle(batchWriteInternal(batch, writeContext, bypassWorkflow),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_BATCH_WRITE_REQUEST);
    }

    private Single<BatchWriteResult> batchWriteInternal(WriteBatch batch, WriteContext writeContext,
                                                        boolean bypassWorkflow) {
        dnpContext.log().debug("Reached Batch Write with byworkflow set to {}", bypassWorkflow);
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        WriteBatchImpl tldbWriteBatch = ProcessChainUtils.injectIdAndOwnerIdToBatch(batch, packContext.getOwnerId(),
                packContext.getContextLogger());
        WorldviewWorkflowHelper.BulkOperationHelper bulkOperationHelper =
                new WorldviewWorkflowHelper.BulkOperationHelper(tldbWriteBatch.getJsonMap(), bypassWorkflow,
                        Collections.synchronizedList(new ArrayList<>()),
                        Collections.synchronizedList(new ArrayList<>()), redisClient,
                        new HashMap<>()).withTldbClient(this);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();

        return WorldviewWorkflowHelper.bulkProcessWorkflowsForBatchWrite(dnpContext, bulkOperationHelper)
                .flatMap(newMap -> requestProcessorChain(newMap, packContext, dbRx, primaryKeyContextualOwnerIdMap)
                        .map(ctx -> Pair.of(ctx, newMap)))
                .flatMap(pair -> {
                    if (bypassWorkflow) {
                        return Single.just(batch);
                    } else {
                        return WorldviewWorkflowHelper.populateUpdatedWriteBatchIfExists(dnpContext, pair.getRight(),
                                batch, dbRx);
                    }
                })
                .flatMap(newBatch -> dbRx.batchWrite(newBatch, packContext, primaryKeyContextualOwnerIdMap))
                .flatMap(batchWriteResult -> {
                    WorkflowTLDBAdapter workflowTLDBAdapter = createWorkflowWorldviewAdapter();
                    workflowTLDBAdapter.setData(batchWriteResult.getDocuments());
                    return bulkOperationHelper.getModifiedJsons() != null
                            && !bulkOperationHelper.getModifiedJsons().isEmpty()
                            ? WorldviewWorkflowHelper.processMultipleTransitions(dnpContext,
                            workflowTLDBAdapter, bulkOperationHelper).map(response -> batchWriteResult)
                            : Single.just(batchWriteResult);
                });
    }

    @Override
    public Single<ReadResult> getMany(List<String> keys, ReadContext readContext) {
        return dbRx.getMany(keys, packContext(readContext));
    }

    @Override
    public Single<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return dbRx.getManyAfterTransaction(keys, dbTxId, packContext(readContext));
    }

    @Override
    public Single<ReadResult> getManyLatest(List<String> keys, ReadContext readContext) {
        return dbRx.getManyLatest(keys, packContext(readContext));
    }

    @Override
    public Single<ReadResult> scan(String lastScanKey, int pageSize, ReadContext readContext) {
        return dbRx.scan(lastScanKey, pageSize, packContext(readContext));
    }

    @Override
    public Single<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize,
                                                   long dbTxId, ReadContext readContext) {
        return dbRx.scanAfterTransaction(lastScanKey, pageSize, dbTxId, packContext(readContext));
    }

    @Override
    public Single<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext readContext) {
        return dbRx.scanLatest(lastScanKey, pageSize, packContext(readContext));
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext readContext) {
        var contextPack = packContext(readContext);
        return dbRx.query(query, contextPack)
                .onErrorResumeNext(e -> getCustomizationAndRetryQuery(e, dbRx, query,
                        contextPack, dbRx::query));
    }

    @Override
    public Single<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return dbRx.queryAfterTransaction(query, dbTxId, packContext(readContext));
    }

    @Override
    public Single<ReadResult> queryLatest(Query query, ReadContext readContext) {
        var contextPack = packContext(readContext);
        return dbRx.queryLatest(query, contextPack)
                .onErrorResumeNext(e -> getCustomizationAndRetryQuery(e, dbRx, query,
                        contextPack, dbRx::queryLatest));
    }

    @Override
    public WriteBatch createWriteBatch() {
        return dbRx.createWriteBatch();
    }

    @Override
    protected ContextLogger getContextLogger() {
        return dnpContext != null ? dnpContext.log() : DEFAULT_LOGGER;
    }

    @Override
    protected String getSolutionId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::solution)
                .map(SolutionClient::id)
                .orElse(null);
    }

    @Override
    protected String getUserId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::userId)
                .orElse(null);
    }

    @Override
    protected String getOwnerId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::ownerId)
                .orElse(null);
    }

    @Override
    protected String getContextualOwnerId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::contextualOwner)
                .orElse(null);
    }

    @Override
    protected String getProcessNetworkId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::processNetworkId)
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
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::appName)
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
    protected Single<Map<Triple<String, String, String>, TLCustomizationCache.Customization>>
                            getCustomization(String solutionId, List<Pair<String, String>> schemaIds,
                                             ContextLogger contextLogger) {
        return redisClient
                .init()
                .flatMap(client -> tlCustomizationCache.getCustomizationFromRedisWithSubType(
                        solutionId, schemaIds, client, contextLogger, true))
                .onErrorResumeNext(Single::error);
    }

    /**
     * Retrieves the ROT schema information for a given solution ID and schema ID to subType mappings.
     *
     * @param solutionId             The Id of the solution.
     * @param schemaIdToSubTypeMap   A map where the key is the schema ID and the value is the corresponding subType.
     * @param schemaIdAndVersionPair A list of pairs where each pair contains a schema ID and its version.
     * @param contextLogger          The context logger for logging debug information.
     * @return a Single that emits a map where key is the schema ID and the value is the corresponding ROT schema info.
     * @throws Exception If an error occurs during the process.
     */
    protected Single<Map<String, TLROTSchemaInfoCache.ROTSchemaInfo>> getROTSchemaInfo(
            String solutionId,
            Map<String, String> schemaIdToSubTypeMap,
            List<Pair<String, Integer>> schemaIdAndVersionPair,
            ContextLogger contextLogger) throws Exception {
        List<Pair<String, String>> schemaIdsAndSubTypes = new ArrayList<>();
        contextLogger.debug("TLDBClientRxImpl.getROTSchemaInfo schemaIdToSubTypeMap : {}", schemaIdToSubTypeMap);
        return SchemaUtils.getPrimaryBusinessSchemaList(schemaIdAndVersionPair, null,
                        dbRx.getInternalDatabase().getSchemaManager())
                .flatMap(primaryBusinessSchemaList -> {
                    contextLogger.debug("TLDBClientRxImpl.getROTSchemaInfo primaryBusinessSchemaList : {}",
                            primaryBusinessSchemaList);
                    for (String primaryBusinessSchemaId : primaryBusinessSchemaList) {
                        if (schemaIdToSubTypeMap.containsKey(primaryBusinessSchemaId)) {
                            schemaIdsAndSubTypes.add(Pair.of(primaryBusinessSchemaId,
                                    schemaIdToSubTypeMap.get(primaryBusinessSchemaId)));
                        }
                    }
                    contextLogger.debug("TLDBClientRxImpl.getROTSchemaInfo schemaIdsAndSubTypes : {}",
                            schemaIdsAndSubTypes);
                    return Single.just(schemaIdsAndSubTypes);
                })
                .flatMap(schemaIdAndSubTypePair ->
                        redisClient.init().flatMap(client ->
                                tlrotSchemaInfoCache.getROTSchemaInfo(
                                        solutionId, moduleContext.getModuleName(), schemaIdAndSubTypePair, client,
                                        contextLogger)
                        )
                )
                .onErrorResumeNext(Single::error);
    }

    @Override
    protected Single<PipelineRequestContextPack> sendFactMessageRequest(PipelineRequestContextPack contextPack) {
        return Single.just(contextPack)
                .flatMap(pack -> Observable.fromIterable(pack.getPipelineRequestContextList())
                        .concatMapSingle(context -> {
                            contextPack.getContextLogger().debug("TLDBClientRxImpl-factMessage: dataModel {}",
                                    context.getDataModel());
                            contextPack.getContextLogger().debug("TLDBClientRxImpl-factMessage: publishing fact "
                                            + "message: {}", context.getDataMeshFactMessage());
                            if (!wvFactGenerationConfig.isFactGenerationDisabled()) {
                                if (context.getDataMeshFactMessage() != null) {
                                    tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum
                                                    .TOTAL_GENERATED_FACT_MESSAGE).increment();
                                    String factId = context.getDataMeshFactMessage().getId();

                                    var messageType = ProcessChainUtils.getDatameshFactMessageType(
                                            dnpContext.transport().messages());
                                    var result = dnpContext.transport().messages()
                                            .publishFact(messageType, context.getDataMeshFactMessage())
                                            .doOnError(e -> {
                                                tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum
                                                        .TOTAL_FAILED_FACT_MESSAGE).increment();
                                                contextPack.getContextLogger().error(
                                                        "DATA_MESH_PUBLISH: TLDBClientRxImpl: Failed to publish "
                                                                + "fact message, factId: " + factId, e);
                                            })
                                            .doOnComplete(() -> {
                                                tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum
                                                        .TOTAL_SUCCESS_FACT_MESSAGE).increment();
                                                contextPack.getContextLogger().info(
                                                        "DATA_MESH_PUBLISH: TLDBClientRxImpl: Successfully "
                                                                + "published fact message, factId: " + factId);
                                            });

                                    if (wvFactGenerationConfig.skipFailingTxInCaseOfErrors()) {
                                        return result
                                                .onErrorResumeNext(e -> Completable.fromSingle(Single.just(context)))
                                                .toSingleDefault(Single.just(context));
                                    } else {
                                        return result
                                                .onErrorResumeNext(ex -> Completable.error(
                                                            new BadRequestException("Failed to publish fact "
                                                            + "message and hence failing the transaction", ex)))
                                                .toSingleDefault(Single.just(context));
                                    }
                                }
                            }
                            return Single.just(context);
                        })
                        .toList()
                        .map(list -> contextPack));
    }

    /*
     * Creates a worldview client to read an existing object
     */
    protected WorkflowTLDBAdapter createWorkflowWorldviewAdapter() {
        return new WorkflowTLDBAdapter() {
            @Override
            public Single<String> readWorkflowObject(String objectIdentifier) {
                ReadContext readContext = ReadContext.builder().build();
                return readObject(objectIdentifier, readContext)
                        .map(jsonString -> {
                            if (jsonString.contains(DOCUMENT_NOT_FOUND)) {
                                return WorldviewWorkflowHelper.getBeginStateJson();
                            } else {
                                return jsonString;
                            }
                        });
            }

            @Override
            public String getWrittenPayload(CommonConditionV1 condition) {
                return results.stream()
                        .filter(entry -> entry.payload().contains(condition.getId()))
                        .findAny().get().payload();
            }

        };
    }

    protected <T> Single<T> wrapInMetricsSingle(Single<T> action, TLDBMetricRegistry.TLDBMetricsEnum metric) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample ->
                        action.doAfterSuccess(success -> {
                            if (tldbMetricRegistry != null) {
                                recordRequestCount(metric);
                                recordTimerMetricData(metric, sample);
                            }
                        })).observeOn(Schedulers.io());
    }

    protected void recordTimerMetricData(TLDBMetricRegistry.TLDBMetricsEnum metricEnum, Timer.Sample sample) {
        long time = sample.stop(tldbMetricRegistry.getTimer(metricEnum));
        tldbMetricRegistry.getTimer(metricEnum).record(time, TimeUnit.NANOSECONDS);
    }

    protected void recordRequestCount(TLDBMetricRegistry.TLDBMetricsEnum metricEnum) {
        tldbMetricRegistry.getCounter(metricEnum).increment();
    }
}