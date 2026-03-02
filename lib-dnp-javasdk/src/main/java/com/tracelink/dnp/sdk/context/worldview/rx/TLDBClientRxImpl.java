package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.TLDBContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.networkadministration.gettracelinkidbycompanyresponsev1.NetworkAdministrationGetTracelinkIdByCompanyResponseV1;
import com.tracelink.dnp.pojos.networkadministration.gettracelinkidbycompanyv1.NetworkAdministrationGetTracelinkIdByCompanyV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientBase;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBOperations;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.api.TLDBWriteOptions;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.utils.common.util.DbUtils;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.elasticsearch.common.Strings;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.rollBackTags;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.updateTags;
import static com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils.toEffectiveSchemaId;

/**
 * TLDB rx client. This client will be created for each event.
 */
public class TLDBClientRxImpl extends TLDBClientBase implements TLDBClientRx {

    private static final ContextLogger DEFAULT_LOGGER = DnpLoggerFactory.builder().createLogger(TLDBClientRxImpl.class);
    private static final String DOCUMENT_NOT_FOUND = "Document not found: ";

    private final TLDBDelegator dbRx;
    private DnpContextRx dnpContext;
    private ModuleContext moduleContext;
    private TLAuthzTokenClient tokenClient;
    private boolean linking;
    private Set<String> linkingOff;
    private RedisClient redisClient;
    private WvFactGenerationConfig wvFactGenerationConfig;

    public TLDBClientRxImpl(TLDBDelegator dbRx) {
        this.dbRx = dbRx;
    }

    /**
     * Create a new TLDBClientRx based on this client but with a different DNP context.
     *
     * @param context - DNP context
     * @return New TLDBClientRx
     */
    public TLDBClientRx clone(DnpContextRx context) {
        TLDBClientRxImpl clone = new TLDBClientRxImpl(dbRx);
        clone.dnpContext = context;
        clone.moduleContext = moduleContext;
        clone.redisClient = redisClient;
        clone.wvFactGenerationConfig = wvFactGenerationConfig;
        return clone.initProcessorChain()
                .setAccessControlContext(tokenClient, isLinking(), moduleContext.getLinkingOff());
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

    public TLAuthzTokenClient getTokenClient() {
        return ((DnpContextRxImpl) dnpContext).getTokenClient();
    }

    /**
     * init processor chain
     * @return TLDBClientImpl
     */
    public TLDBClientRxImpl initProcessorChain() {
        tlCustomizationCache = new TLCustomizationCache(dnpContext.transport().events(),
                dbRx.getInternalDatabase().getSchemaManager());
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
        return insertOne(json, writeContext, bypassWorkflow());
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext writeContext, boolean bypassWorkflow) {
        setPartnerNodesInTLDBContext(writeContext);
        setPartnerNodesForAppMembership(writeContext);
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        AtomicReference<String> modifiedJson = new AtomicReference<>(ProcessChainUtils
                .injectIdAndOwnerId(json, packContext.getOwnerId(),
                        packContext.getContextLogger()));
        getContextLogger().debug(() -> "modified json: " + modifiedJson.get());
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        String jsonBeforeStatusUpdate = modifiedJson.get();
        return SchemaUtils.getAttachmentsMap(getSolutionId(), modifiedJson, tlrotSchemaInfoCache, getContextLogger(),
                tlCustomizationCache)
                .flatMap(pair ->
                        Gen2WVFileOperationsUtils.validateAttachments(
                                        pair.getRight(), s3ClientRx, getContextLogger())
                                .map(valid -> pair)
                )
                .flatMap(attachmentsListWithId -> {
                    getContextLogger().debug(() -> "attachmentsListWithId: " + attachmentsListWithId);
                    JsonObject jsonObjectBeforeUpdate = JsonObject.fromJson(jsonBeforeStatusUpdate).get();
                    getContextLogger().debug(() -> "insertOne: attachmentsListWithId: "
                            + attachmentsListWithId.getLeft() + ", " + attachmentsListWithId.getRight());
                    try {
                        getContextLogger().debug(() -> "updating tags for : " + jsonObjectBeforeUpdate);
                        return updateTags(jsonObjectBeforeUpdate,
                                s3ClientRx, attachmentsListWithId.getRight(), getContextLogger())
                                .flatMap(putTagsResults -> {
                                    getContextLogger().debug(() -> "putTagsResults: " + putTagsResults);
                                    getContextLogger().debug(() -> "going for tldb persistence");
                                    return wrapInMetricsSingle(insertOneInternal(modifiedJson.get(), writeContext,
                                                    bypassWorkflow),
                                            TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_ONE_REQUEST);
                                }).onErrorResumeNext(err -> {
                                    getContextLogger().error("Something went wrong while persisting object to TLDB",
                                            err);
                                    return rollBackTags(s3ClientRx, attachmentsListWithId.getRight(),
                                            getContextLogger())
                                            .flatMap(rollbackResponse -> Single.error(err));
                                });
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
    }

    private Single<WriteResult> insertOneInternal(String modifiedJson, WriteContext writeContext,
                                                  boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        CommonConditionV1 condition = new CommonConditionV1();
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
                    Map<String, String> idToOperationMap = new HashMap<>();
                    return getDataMapWithActonType(FactGenerator.Action.CREATE, List.of(writeJson))
                            .flatMap(map -> requestProcessorChain(map, packContext, dbRx,
                                    primaryKeyContextualOwnerIdMap,idToOperationMap))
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
                                            dnpContext, workflowTLDBAdapter, redisClient, subWorkflowObjectType,
                                            workflowData, null))
                            .map(pair -> result);
                });
    }

    @Override
    public Single<ReadResult> getOne(String key, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE).increment();
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_TIME)
                .record(() -> dbRx.getOne(key, packContext(readContext)));
    }

    @Override
    public Single<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return wrapInMetricsSingle(dbRx.getOneAfterTransaction(key, dbTxId, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> getOneLatest(String key, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return wrapInMetricsSingle(dbRx.getOneLatest(key, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_LATEST_REQUEST);
    }

    @Override
    public Single<ReadResult> getById(String id, Set<String> schemaIds, ReadContext context) {
        setPartnerNodesInTLDBContext(context);
        setPartnerNodesForAppMembership(context);
        return dbRx.getById(id, schemaIds, packContext(context));
    }

    @Override
    public Single<WriteResult> saveOne(String json, WriteContext writeContext) {
        return saveOne(json, writeContext, bypassWorkflow());
    }

    /**
     *
     * @param json json
     * @param writeContext writcontext
     * @param bypassWorkflow bypassworkflow
     * @return WriteResult
     */
    public Single<WriteResult> saveOne(String json, WriteContext writeContext, boolean bypassWorkflow) {
        setPartnerNodesInTLDBContext(writeContext);
        setPartnerNodesForAppMembership(writeContext);
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        AtomicReference<String> modifiedJson = new AtomicReference<>(
                ProcessChainUtils.injectIdAndOwnerId(json, packContext.getOwnerId(), packContext.getContextLogger()));
        AtomicReference<FactGenerator.Action> action = new AtomicReference<>(FactGenerator.Action.CREATE);
        ReadResultEntryCache readResultEntryCache = new ReadResultEntryCache();
        AtomicReference<String> pk = new AtomicReference<>("");
        try {
            List<JsonNode> jsonNodes = ProcessChainUtils.convertToJsonNode(List.of(modifiedJson.get()));
            JsonNode jsonNode = jsonNodes.get(0);
            String schemaId = toEffectiveSchemaId(ProcessChainUtils.extractSchemaId(jsonNode));
            String id = ProcessChainUtils.extractId(jsonNode);
            pk.set(DbUtils.generatePrimaryKey(schemaId, id));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        return dbRx.getMany(List.of(pk.get()), genNewReadContextPack())
                .map(ReadResult::documents)
                .flatMap(entryList -> {
                    for (ReadResultEntry entry : entryList) {
                        entry.primaryKey().ifPresent(primaryKey -> {
                            readResultEntryCache.put(pk.get(), entry);
                            action.set(FactGenerator.Action.UPDATE);
                        });
                    }
                    S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
                    String jsonBeforeStatusUpdate = modifiedJson.get();
                    getContextLogger().debug(() -> "saveOne:modified json: " + jsonBeforeStatusUpdate);
                    return SchemaUtils.getAttachmentsMap(getSolutionId(), modifiedJson, tlrotSchemaInfoCache,
                                    getContextLogger(), tlCustomizationCache)
                            .flatMap(pair ->
                                    Gen2WVFileOperationsUtils.validateAttachments(
                                            pair.getRight(), s3ClientRx, getContextLogger())
                                            .map(valid -> pair)
                            )
                            .flatMap(attachmentsListWithId -> {
                                getContextLogger().debug(() -> "saveOne:attachmentsListWithId: "
                                        + attachmentsListWithId);
                                JsonObject jsonObjectBeforeUpdate =
                                        JsonObject.fromJson(jsonBeforeStatusUpdate).get();
                                try {
                                    getContextLogger().debug(() ->
                                            "saveOne:jsonObjectBeforeUpdate: " + jsonObjectBeforeUpdate);
                                    return updateTags(jsonObjectBeforeUpdate, s3ClientRx,
                                            attachmentsListWithId.getRight(), getContextLogger())
                                            .flatMap(putTagsResults -> {
                                                getContextLogger().debug(() -> "putTagsResults: " + putTagsResults);
                                                getContextLogger().debug(() -> "going for tldb persistence");
                                                return wrapInMetricsSingle(
                                                        saveOneInternal(modifiedJson.get(), writeContext,
                                                                bypassWorkflow, action.get(), readResultEntryCache),
                                                        TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_ONE_REQUEST);
                                            }).onErrorResumeNext(err -> {
                                                getContextLogger().error("Error during TLDB persistence", err);
                                                return rollBackTags(s3ClientRx, attachmentsListWithId.getRight(),
                                                        getContextLogger())
                                                        .flatMap(rollbackResponse ->
                                                                Single.error(err));
                                            });
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
                });
    }

    private Single<WriteResult> saveOneInternal(String modifiedJson, WriteContext writeContext,
                                                boolean bypassWorkflow, FactGenerator.Action action,
                                                ReadResultEntryCache readResultEntryCache) {
        CommonConditionV1 condition = new CommonConditionV1();
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        AtomicReference<String> subWorkflowId = new AtomicReference<>("");
        WorkflowData workflowData = new WorkflowData();
        Map<String,String> idToOperationMap = new HashMap<>(); //map of doc id and operation (create/update/delete)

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
                .andThen(getDataMapWithActonType(action, List.of(modifiedJson))
                        .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                                idToOperationMap, readResultEntryCache))
                        .flatMap(ctx -> dbRx.saveOne(modifiedJson, packContext, primaryKeyContextualOwnerIdMap,
                                idToOperationMap, readResultEntryCache))
                        .flatMap(result -> {
                            WorkflowTLDBAdapter workflowTLDBAdapter = createWorkflowWorldviewAdapter();
                            workflowTLDBAdapter.setData(result.documents());
                            return JsonObject.fromJson(modifiedJson)
                                    .toSingle()
                                    .map(objType -> WorldviewWorkflowHelper.getObjectTypeFromJson(dnpContext, objType))
                                    .flatMap(subWorkflowObjectType -> WorldviewWorkflowHelper
                                            .processTransition(condition, bypassWorkflow, dnpContext,
                                                    workflowTLDBAdapter, redisClient, subWorkflowObjectType,
                                                    workflowData, null))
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
        setPartnerNodesInTLDBContext(context);
        setPartnerNodesForAppMembership(context);
        return wrapInMetricsSingle(dbRx.getByIdAfterTransaction(id, schemaIds, dbTxId, packContext(context)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_BY_ID_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> getByIdLatest(String id, Set<String> schemaIds, ReadContext context) {
        setPartnerNodesInTLDBContext(context);
        setPartnerNodesForAppMembership(context);
        return wrapInMetricsSingle(dbRx.getByIdLatest(id, schemaIds, packContext(context)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_BY_ID_LATEST_REQUEST);
    }

    @Override
    public Single<DeleteResult> deleteOne(String key, WriteContext writeContext) {
        setPartnerNodesInTLDBContext(writeContext);
        setPartnerNodesForAppMembership(writeContext);
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String, String> idToOperationMap = new HashMap<>();
        return getDataMapWithActonType(FactGenerator.Action.DELETE, List.of(key))
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.deleteOne(key, packContext, primaryKeyContextualOwnerIdMap));
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext writeContext) {
        return insertMany(jsons, writeContext, bypassWorkflow());
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext writeContext, boolean bypassWorkflow) {
        setPartnerNodesInTLDBContext(writeContext);
        setPartnerNodesForAppMembership(writeContext);
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        getContextLogger().debug(() -> "insertMany:modifiedJsons:" + modifiedJsons);
        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments =
                new ConcurrentHashMap<>();
        return Observable.fromIterable(modifiedJsons).flatMapSingle(modifiedJson -> {
            AtomicReference<String> modifiedJsonAtomic = new AtomicReference<>(modifiedJson);
            S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
            return SchemaUtils.getAttachmentsMap(getSolutionId(), modifiedJsonAtomic, tlrotSchemaInfoCache,
                    getContextLogger(), tlCustomizationCache)
                    .flatMap(pair ->
                            Gen2WVFileOperationsUtils.validateAttachments(
                                    pair.getRight(), s3ClientRx, getContextLogger())
                                    .map(valid -> pair)
                    )
                    .map(fileAttachmentsPair -> {
                        fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
                        return modifiedJsonAtomic.get();
                    });
        }).toList().doOnSuccess(strings -> {
            getContextLogger().debug(() -> "insertMany:updatedJsons:" + strings);
            getContextLogger().debug(() -> "insertMany:fileAttachments:" + fileAttachments);
        }).flatMap(updatedJsonsList -> {
            S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
            return updateTagsInBatch(modifiedJsons,s3ClientRx, fileAttachments,getContextLogger())
                    .andThen(wrapInMetricsSingle(insertManyInternal(updatedJsonsList, writeContext, bypassWorkflow),
                            TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_MANY_REQUEST));
        });
    }

    private Single<WriteResult> insertManyInternal(List<String> modifiedJsons, WriteContext writeContext,
                                                   boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        WorldviewWorkflowHelper.BulkOperationHelper bulkOperationHelper =
                new WorldviewWorkflowHelper.BulkOperationHelper(modifiedJsons, bypassWorkflow,
                        Collections.synchronizedList(new ArrayList<>()),
                        Collections.synchronizedList(new ArrayList<>()), redisClient,
                        new HashMap<>());
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String, String> idToOperationMap = new HashMap<>();
        return WorldviewWorkflowHelper
                .beginMultipleTransitions(dnpContext, bulkOperationHelper)
                .flatMap(writeJson -> getDataMapWithActonType(FactGenerator.Action.CREATE, writeJson)
                        .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                                idToOperationMap))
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
        return saveMany(jsons, writeContext, bypassWorkflow());
    }

    @Override
    public Single<WriteResult> saveMany(List<String> jsons, WriteContext writeContext, boolean bypassWorkflow) {
        setPartnerNodesInTLDBContext(writeContext);
        setPartnerNodesForAppMembership(writeContext);
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        getContextLogger().debug(() -> "saveMany:modifiedJsons:" + modifiedJsons);
        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments =
                new ConcurrentHashMap<>();
        return Observable.fromIterable(modifiedJsons).flatMapSingle(modifiedJson -> {
            AtomicReference<String> modifiedJsonAtomic = new AtomicReference<>(modifiedJson);
            S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
            return SchemaUtils.getAttachmentsMap(getSolutionId(), modifiedJsonAtomic, tlrotSchemaInfoCache,
                    getContextLogger(), tlCustomizationCache)
                    .flatMap(pair ->
                            Gen2WVFileOperationsUtils.validateAttachments(
                                            pair.getRight(), s3ClientRx, getContextLogger())
                                    .map(valid -> pair)
                    )
                    .map(fileAttachmentsPair -> {
                        fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
                        return modifiedJsonAtomic.get();
                    });
        }).toList().doOnSuccess(updatedJsonsList -> {
            getContextLogger().debug(() -> "saveMany:updatedJsons: " + updatedJsonsList);
            getContextLogger().debug(() -> "saveMany:fileAttachments: " + fileAttachments);
        }).flatMap(updatedJsonsList -> {
            S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
            return updateTagsInBatch(modifiedJsons, s3ClientRx, fileAttachments, getContextLogger())
                    .andThen(wrapInMetricsSingle(saveManyInternal(updatedJsonsList, writeContext, bypassWorkflow),
                            TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_MANY_REQUEST));
        });
    }

    private Single<WriteResult> saveManyInternal(List<String> jsons, WriteContext writeContext,
                                                 boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        ReadResultEntryCache readResultEntryCache = new ReadResultEntryCache();
        List<String> modifiedSaveCreateJsons = new ArrayList<>();
        List<String> modifiedSaveUpdateJsons = new ArrayList<>();
        Map<String, String> mapPkToRequestedDoc = new HashMap<>();
        Map<String, Boolean> mapPkToIsExists = new HashMap<>();

        List<String> pks = new ArrayList<>();
        try {
            for (JsonNode jsonNode : ProcessChainUtils.convertToJsonNode(modifiedJsons)) {
                String schemaId = toEffectiveSchemaId(ProcessChainUtils.extractSchemaId(jsonNode));
                String id = ProcessChainUtils.extractId(jsonNode);
                String pk = DbUtils.generatePrimaryKey(schemaId, id);
                mapPkToRequestedDoc.put(pk, JsonUtils.toJsonString(jsonNode));
                mapPkToIsExists.put(pk, false);
                pks.add(pk);
            }
        } catch (Exception e) {
            return Single.error(e);
        }

        return dbRx.getMany(pks, genNewReadContextPack())
                .map(ReadResult::documents)
                .flatMap(entryList -> {
                    for (ReadResultEntry entry : entryList) {
                        entry.primaryKey().ifPresent(pk -> {
                            readResultEntryCache.put(pk, entry);
                            mapPkToIsExists.put(pk, true);
                        });
                    }
                    for (String pk : pks) {
                        String doc = mapPkToRequestedDoc.get(pk);
                        if (Boolean.TRUE.equals(mapPkToIsExists.get(pk))) {
                            modifiedSaveUpdateJsons.add(doc);
                        } else {
                            modifiedSaveCreateJsons.add(doc);
                        }
                    }
                    WorldviewWorkflowHelper.BulkOperationHelper bulkOperationHelper =
                            new WorldviewWorkflowHelper.BulkOperationHelper(modifiedJsons, bypassWorkflow,
                                    Collections.synchronizedList(new ArrayList<>()),
                                    redisClient, new HashMap<>()).withTldbClient(this);
                    Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
                    Map<String, String> idToOperationMap = new HashMap<>();

                    return WorldviewWorkflowHelper.bulkProcessWorkflow(dnpContext, bulkOperationHelper)
                            .andThen(getDataMapWithActionType(modifiedSaveUpdateJsons, modifiedSaveCreateJsons))
                            .flatMap(map -> requestProcessorChain(
                                    map, packContext, dbRx, primaryKeyContextualOwnerIdMap, idToOperationMap,
                                    readResultEntryCache))
                            .flatMap(ctx -> dbRx.saveMany(modifiedJsons, packContext,
                                    primaryKeyContextualOwnerIdMap, readResultEntryCache))
                            .flatMap(result -> {
                                WorkflowTLDBAdapter workflowTLDBAdapter = createWorkflowWorldviewAdapter();
                                workflowTLDBAdapter.setData(result.documents());
                                return WorldviewWorkflowHelper.processMultipleTransitions(
                                                dnpContext, workflowTLDBAdapter, bulkOperationHelper)
                                        .map(ignore -> result);
                            });
                });
    }

    @Override
    public Single<DeleteResult> deleteMany(List<String> keys, WriteContext writeContext) {
        setPartnerNodesInTLDBContext(writeContext);
        setPartnerNodesForAppMembership(writeContext);
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String, String> idToOperationMap = new HashMap<>();
        return getDataMapWithActonType(FactGenerator.Action.DELETE, keys)
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.deleteMany(keys, packContext, primaryKeyContextualOwnerIdMap,
                        getMaxDeleteLimit()));
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext) {
        return batchWrite(batch, writeContext, bypassWorkflow());
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext, boolean bypassWorkflow) {
        setPartnerNodesInTLDBContext(writeContext);
        setPartnerNodesForAppMembership(writeContext);
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        WriteBatchImpl tldbWriteBatch = ProcessChainUtils.injectIdAndOwnerIdToBatch(batch, packContext.getOwnerId(),
                packContext.getContextLogger());

        List<String> createJsonsList = new ArrayList<>();
        List<String> updateJsonsList = new ArrayList<>();
        List<String> saveJsonsList = new ArrayList<>();
        tldbWriteBatch.getTLDBOperationsJsonMap().forEach((key, value) -> {
            if (key == TLDBOperations.CREATE) {
                createJsonsList.addAll(value);
            } else if (key == TLDBOperations.UPDATE) {
                updateJsonsList.addAll(value);
            } else if (key == TLDBOperations.SAVE) {
                saveJsonsList.addAll(value);
            }
        });
        List<String> combinedJsonsList = new ArrayList<>();
        combinedJsonsList.addAll(createJsonsList);
        combinedJsonsList.addAll(updateJsonsList);
        combinedJsonsList.addAll(saveJsonsList);

        List<JsonNode> jsonNodes = null;
        List<JsonNode> jsonNodesForUpdates = null;
        try {
            jsonNodes = ProcessChainUtils.convertToJsonNode(saveJsonsList);
            jsonNodesForUpdates = ProcessChainUtils.convertToJsonNode(updateJsonsList);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        List<String> pks = new ArrayList<>();
        Map<String, Boolean> mapPkToBoolean = new HashMap<>();
        for (JsonNode jsonNode : jsonNodes) {
            String schemaId = toEffectiveSchemaId(ProcessChainUtils.extractSchemaId(jsonNode));
            String id = ProcessChainUtils.extractId(jsonNode);
            String pk = DbUtils.generatePrimaryKey(schemaId, id);
            mapPkToBoolean.put(pk, false);
            pks.add(pk);
        }

        //Add pks for getMany
        for (JsonNode jsonNode : jsonNodesForUpdates) {
            String schemaId = toEffectiveSchemaId(ProcessChainUtils.extractSchemaId(jsonNode));
            String id = ProcessChainUtils.extractId(jsonNode);
            String pk = DbUtils.generatePrimaryKey(schemaId, id);
            pks.add(pk);
        }
        ReadResultEntryCache readResultEntryCache = new ReadResultEntryCache();
        Single<Map<String, Boolean>> mapPkToIsExistsSingle = Single.just(Collections.emptyMap());
        if (!pks.isEmpty()) {
            mapPkToIsExistsSingle = dbRx.getMany(pks, genNewReadContextPack())
                    .map(ReadResult::documents).map(readResultEntryList -> {
                        for (ReadResultEntry readResultEntry : readResultEntryList) {
                            Optional<String> optionalPk = readResultEntry.primaryKey();
                            optionalPk.ifPresent(primaryKey -> {
                                if (mapPkToBoolean.containsKey(primaryKey)) {
                                    //this will done only for the saveJsonLists as per legacy code
                                    mapPkToBoolean.put(primaryKey, true);
                                }
                                readResultEntryCache.put(primaryKey, readResultEntry);
                            });
                        }
                        return mapPkToBoolean;
                    });
        }

        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments =
                new ConcurrentHashMap<>();
        Single<List<String>> updatedCreateJsonsListSingle = Observable.fromIterable(createJsonsList)
                .flatMapSingle(createJson -> {
                    S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview())
                            .getRawS3Client();
                    AtomicReference<String> createJsonAtomic = new AtomicReference<>(createJson);
                    return SchemaUtils.getAttachmentsMap(
                            getSolutionId(), createJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    ).flatMap(pair ->
                            Gen2WVFileOperationsUtils.validateAttachments(
                                            pair.getRight(), s3ClientRx, getContextLogger())
                                    .map(valid -> pair)
                    ).doOnSuccess(fileAttachmentsPair -> {
                        fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
                    }).map(fileAttachmentsPair -> createJsonAtomic.get());
                }).toList();

        Single<List<String>> updatedUpdateJsonsListSingle = Observable.fromIterable(updateJsonsList)
                .flatMapSingle(updateJson -> {
                    AtomicReference<String> updateJsonAtomic = new AtomicReference<>(updateJson);
                    S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview())
                            .getRawS3Client();
                    return SchemaUtils.getAttachmentsMap(
                            getSolutionId(), updateJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    ).flatMap(pair ->
                            Gen2WVFileOperationsUtils.validateAttachments(
                                            pair.getRight(), s3ClientRx, getContextLogger())
                                    .map(valid -> pair)
                    ).doOnSuccess(fileAttachmentsPair -> {
                        fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
                    }).map(fileAttachmentsPair -> updateJsonAtomic.get());
                }).toList();

        Single<List<String>> updatedSaveJsonsListSingle = Observable.fromIterable(saveJsonsList)
                .flatMapSingle(saveJson -> {
                    AtomicReference<String> saveJsonAtomic = new AtomicReference<>(saveJson);
                    S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview())
                            .getRawS3Client();
                    return SchemaUtils.getAttachmentsMap(
                            getSolutionId(), saveJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    ).flatMap(pair ->
                            Gen2WVFileOperationsUtils.validateAttachments(
                                            pair.getRight(), s3ClientRx, getContextLogger())
                                    .map(valid -> pair)
                    ).doOnSuccess(fileAttachmentsPair -> {
                        fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
                    }).map(fileAttachmentsPair -> saveJsonAtomic.get());
                }).toList();

        return Single.zip(updatedCreateJsonsListSingle, updatedUpdateJsonsListSingle, updatedSaveJsonsListSingle,
                        mapPkToIsExistsSingle, (updatedCreateJsonsList, updatedUpdateJsonsList,
                 updatedSaveJsonsList, mapPkToIsExists) -> {
                    getContextLogger().debug(() -> "batchWrite:combinedJsonsList:" + combinedJsonsList);
                    getContextLogger().debug(() -> "batchWrite:updatedCreateJsonsList:" + updatedCreateJsonsList);
                    getContextLogger().debug(() -> "batchWrite:updatedUpdateJsonsList:" + updatedUpdateJsonsList);

                    TLDBWriteBatchImpl tldbWriteBatchImpl = (TLDBWriteBatchImpl) tldbWriteBatch.toTLDBWriteBatch();
                    TLDBWriteOptions existingWriteOptions = tldbWriteBatchImpl.getTldbWriteOptions();
                    WriteOptions newWriteOptions = toWriteOptions(existingWriteOptions);
                    WriteBatchImpl updatedTldbWriteBatch = new WriteBatchImpl(getContextLogger());
                    if (!updateJsonsList.isEmpty()) {
                        updatedTldbWriteBatch.update(updatedUpdateJsonsList, newWriteOptions);
                    }
                    if (!createJsonsList.isEmpty()) {
                        updatedTldbWriteBatch.create(updatedCreateJsonsList, newWriteOptions);
                    }
                    if (!saveJsonsList.isEmpty()) {
                        List<JsonNode> jsons = ProcessChainUtils.convertToJsonNode(updatedSaveJsonsList);
                        List<String> modifiedSaveCreateJsons = new ArrayList<>();
                        List<String> modifiedSaveUpdateJsons = new ArrayList<>();
                        for (JsonNode jsonNode : jsons) {
                            String schemaId = toEffectiveSchemaId(ProcessChainUtils.extractSchemaId(jsonNode));
                            String id = ProcessChainUtils.extractId(jsonNode);
                            String pk = DbUtils.generatePrimaryKey(schemaId, id);
                            if (mapPkToIsExists.get(pk) == true) {
                                modifiedSaveUpdateJsons.add(JsonUtils.toJsonString(jsonNode));
                            } else {
                                modifiedSaveCreateJsons.add(JsonUtils.toJsonString(jsonNode));
                            }
                        }
                        if (!modifiedSaveUpdateJsons.isEmpty()) {
                            updatedTldbWriteBatch.save(modifiedSaveUpdateJsons, newWriteOptions);
                        }
                        if (!modifiedSaveCreateJsons.isEmpty()) {
                            updatedTldbWriteBatch.saveCreate(modifiedSaveCreateJsons, newWriteOptions);
                        }
                    }
                    if (tldbWriteBatch.getJsonMap().containsKey(FactGenerator.Action.DELETE)
                            && !tldbWriteBatch.getJsonMap().get(FactGenerator.Action.DELETE).isEmpty()) {
                        updatedTldbWriteBatch.delete(tldbWriteBatch.getJsonMap()
                                .computeIfAbsent(FactGenerator.Action.DELETE,
                                        k -> new ArrayList<>()), newWriteOptions);
                    }

                    getContextLogger().debug(() -> "batchWrite:updatedTldbWriteBatch:" + updatedTldbWriteBatch
                            .getJsonMap());
                    S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview())
                            .getRawS3Client();

                    return Pair.of(updatedTldbWriteBatch, s3ClientRx);
                })
                .flatMap(pair -> {
                    WriteBatchImpl updatedTldbWriteBatch = pair.getLeft();
                    S3ClientRxImpl s3ClientRx = pair.getRight();
                    return updateTagsInBatch(combinedJsonsList, s3ClientRx, fileAttachments, getContextLogger())
                            .andThen(wrapInMetricsSingle(batchWriteInternal(updatedTldbWriteBatch, packContext,
                                            bypassWorkflow, readResultEntryCache),
                                    TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_BATCH_WRITE_REQUEST));
                });
    }

    private Single<BatchWriteResult> batchWriteInternal(WriteBatchImpl tldbWriteBatch,
                                                        TLDBDelegator.WriteContextPack packContext,
                                                        boolean bypassWorkflow,
                                                        ReadResultEntryCache readResultEntryCache) {
        dnpContext.log().debug(() -> " batchWriteInternal:tldbWriteBatch:" + tldbWriteBatch.getJsonMap());
        dnpContext.log().debug(() -> "Reached Batch Write with bypassWorkflow set to " + bypassWorkflow);
        //TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        WorldviewWorkflowHelper.BulkOperationHelper bulkOperationHelper =
                new WorldviewWorkflowHelper.BulkOperationHelper(tldbWriteBatch.getJsonMap(), bypassWorkflow,
                        Collections.synchronizedList(new ArrayList<>()),
                        Collections.synchronizedList(new ArrayList<>()), redisClient,
                        new HashMap<>()).withTldbClient(this);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String, String> idToOperationMap = new HashMap<>();
        return WorldviewWorkflowHelper.bulkProcessWorkflowsForBatchWrite(dnpContext, bulkOperationHelper)
                .flatMap(newMap -> requestProcessorChain(newMap, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap, readResultEntryCache)
                        .map(ctx -> Pair.of(ctx, newMap)))
                .flatMap(pair -> {
                    if (bypassWorkflow) {
                        return Single.just(tldbWriteBatch);
                    } else {
                        return WorldviewWorkflowHelper.populateUpdatedWriteBatchIfExists(dnpContext, pair.getRight(),
                                tldbWriteBatch, dbRx);
                    }
                })
                .flatMap(newBatch -> dbRx.batchWrite(newBatch, packContext, primaryKeyContextualOwnerIdMap,
                        getMaxDeleteLimit(), readResultEntryCache))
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
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return dbRx.getMany(keys, packContext(readContext));
    }

    @Override
    public Single<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return wrapInMetricsSingle(dbRx.getManyAfterTransaction(keys, dbTxId, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_MANY_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> getManyLatest(List<String> keys, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return wrapInMetricsSingle(dbRx.getManyLatest(keys, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_MANY_LATEST_REQUEST);
    }

    @Override
    public Single<ReadResult> scan(String lastScanKey, int pageSize, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return wrapInMetricsSingle(dbRx.scan(lastScanKey, pageSize, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SCAN_REQUEST);
    }

    @Override
    public Single<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize,
                                                   long dbTxId, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return wrapInMetricsSingle(dbRx.scanAfterTransaction(lastScanKey, pageSize, dbTxId, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SCAN_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return wrapInMetricsSingle(dbRx.scanLatest(lastScanKey, pageSize, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SCAN_LATEST_REQUEST);
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        var contextPack = packContext(readContext);
        return getCustomizationSchemasForQuery(dbRx, query,contextPack)
                .flatMap(db -> dbRx.query(query, contextPack));
    }

    @Override
    public Single<ReadResult> queryAllPages(Query query, ReadContext readContext) {
        return query(query, readContext)
                .flatMap(readResult -> {
                    getContextLogger().debug("queryAllPages: returned result with pagingInfo: "
                            + readResult.pagingInfo() +  " number of docs: " + readResult.documents().size());
                    if (!StringUtils.isEmpty(readResult.pagingInfo())
                            && readResult.documents().size() == query.getMaximumResults()) {
                        query.setPagingInfo(readResult.pagingInfo());
                        return queryRemainingPages(query, readResult, readContext, false);
                    }
                    return Single.just(readResult);
                });
    }

    private Single<ReadResult> queryRemainingPages(Query query, ReadResult readResult, ReadContext readContext,
                                                   boolean isLatest) {
        AtomicReference<Boolean> stop = new AtomicReference<>(false);
        return Single.defer(() -> {
            Single<ReadResult> result = isLatest ? queryLatest(query, readContext) : query(query, readContext);
            return result.doOnSuccess(newResult -> {
                getContextLogger().debug("queryRemainingPages: returned result with pagingInfo: "
                        + readResult.pagingInfo() + " number of docs: " + readResult.documents().size());
                if (StringUtils.isEmpty(newResult.pagingInfo())
                        || newResult.documents().size() < query.getMaximumResults()) {
                    stop.set(true);
                }
                readResult.documents().addAll(newResult.documents());
                query.setPagingInfo(newResult.pagingInfo());
            });
        }).repeatUntil(stop::get).ignoreElements()
                .andThen(Single.fromCallable(() -> {
                    if (readResult instanceof WorldviewReadResultImpl) {
                        ((WorldviewReadResultImpl) readResult).setPagingInfo("");
                    }
                    return readResult;
                }));
    }

    @Override
    public Single<ReadResult> queryAllPagesLatest(Query query, ReadContext readContext) {
        return queryLatest(query, readContext)
                .flatMap(readResult -> {
                    getContextLogger().debug("queryAllPagesLatest: returned result with pagingInfo: "
                                    + readResult.pagingInfo() +  " number of docs: " + readResult.documents().size());
                    if (!StringUtils.isEmpty(readResult.pagingInfo())
                            && readResult.documents().size() == query.getMaximumResults()) {
                        query.setPagingInfo(readResult.pagingInfo());
                        return queryRemainingPages(query, readResult, readContext, true);
                    }
                    return Single.just(readResult);
                });
    }


    /**
     * sets partners for given owner
     * @param tldbContext TLDBContext
     */
    public void setPartnerNodesInTLDBContext(TLDBContext tldbContext) {
        TLAuthzTokenClient tokenClient = getTokenClient();
        String processNetworkId = getProcessNetworkId();
        List<ProcessNetworkMembership> memberships = tokenClient.getProcessNetworkMemberships();
        List<String> partnerNodes = getPartnerNetworkNodeIdsFromProcessNetworkMemberships(processNetworkId,
                memberships);
        dnpContext.log().debug(() -> "Partner nodes from process network memberships: " + partnerNodes);
        tldbContext.setPartnerNodesForOwner(partnerNodes);
    }

    /**
     * sets partners of appMemberships for given owner
     * @param tldbContext TLDBContext
     */
    public void setPartnerNodesForAppMembership(TLDBContext tldbContext) {
        TLAuthzTokenClient tokenClient = getTokenClient();
        String appName = getAppName();
        String ownerId = getOwnerId();
        List<ApplicationMembership> memberships = tokenClient.getApplicationMemberships();
        List<String> partnerNodes = getPartnerNodesFromMemberships(appName, ownerId, memberships);
        dnpContext.log().debug(() -> "Partner nodes from application memberships: " + partnerNodes);
        tldbContext.setPartnersByAppMemberships(partnerNodes);
    }

    /**
     * return list of partners
     * @param processNetworkId process network id
     * @param memberships list of memberships
     * @return list of partners
     */
    public List<String> getPartnerNetworkNodeIdsFromProcessNetworkMemberships(
            String processNetworkId, List<ProcessNetworkMembership> memberships) {
        dnpContext.log().debug(() -> "Fetching partners for processNetworkId: " + processNetworkId);
        return memberships.stream()
                .filter(membership -> membership.processNetworkId().equals(processNetworkId))
                .flatMap(membership -> membership.partnerNetworkNodeIds().stream())
                .collect(Collectors.toList());
    }

    /**
     * return list of partners
     * @param appName appName of the client
     * @param ownerId ownerId of the client
     * @param memberships list of memberships
     * @return list of partners present in ApplicationMemberships
     */
    public List<String> getPartnerNodesFromMemberships(
            String appName, String ownerId, List<ApplicationMembership> memberships) {
        dnpContext.log().debug(() -> "Fetching ApplicationMembership partners for appName: "
                + appName + " and ownerId : " + ownerId);
        return memberships.stream()
                .filter(membership -> membership.applicationName().equals(appName)
                        && membership.applicationOwnerNetworkNodeId().equals(ownerId))
                .flatMap(membership -> membership.partnerNetworkNodeIds().stream())
                .collect(Collectors.toList());
    }

    @Override
    public Single<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        return wrapInMetricsSingle(dbRx.queryAfterTransaction(query, dbTxId, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_QUERY_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> queryLatest(Query query, ReadContext readContext) {
        setPartnerNodesInTLDBContext(readContext);
        setPartnerNodesForAppMembership(readContext);
        var contextPack = packContext(readContext);
        var customizationSchemaForQuery = getCustomizationSchemasForQuery(dbRx, query, contextPack)
                .flatMap(db -> dbRx.queryLatest(query, contextPack));
        return wrapInMetricsSingle(
                customizationSchemaForQuery, TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_QUERY_LATEST_REQUEST);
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
    public String getProcessNetworkId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::processNetworkId)
                .orElse(null);
    }

    @Override
    protected String getServiceId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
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
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::appName)
                .orElse(null);
    }

    /**
     * Extracts the partner network node ID from the DNP context.
     * This method navigates through the optional DnpContextRx hierarchy to retrieve
     * the partner network node ID from the event headers. If any part of the chain
     * is null or empty, it returns null.
     *
     * @return the partner network node ID if present in the context hierarchy, null otherwise
     */
    @Override
    protected String getPartnerNetworkNodeId() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::partnerNetworkNodeId)
                .orElse(null);
    }

    /**
     * Extracts the businessObject from the DNP context.
     * This method navigates through the optional DnpContextRx hierarchy to retrieve
     * the businessObject from the event headers. If any part of the chain
     * is null or empty, it returns null.
     *
     * @return businessObject if present in the context hierarchy, null otherwise
     */
    @Override
    protected String getBusinessObject() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::businessObject)
                .orElse(null);
    }

    /**
     * Extracts the baseObjectType from the DNP context.
     * This method navigates through the optional DnpContextRx hierarchy to retrieve
     * the baseObjectType from the event headers. If any part of the chain
     * is null or empty, it returns null.
     *
     * @return baseObjectType if present in the context hierarchy, null otherwise
     */
    @Override
    protected String getBaseObjectType() {
        return Optional.ofNullable(dnpContext)
                .map(DnpContextRx::headers)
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
                .map(DnpContextRx::headers)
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
    protected Single<Map<Triple<String, String, String>, TLCustomizationCache.Customization>> getCustomization(
            String solutionId, List<Pair<String, String>> schemaIds, ContextLogger contextLogger) {
        return redisClient
                .init()
                .flatMap(client -> tlCustomizationCache.getCustomizationFromRedisWithSubType(
                        solutionId, schemaIds, client, contextLogger, true))
                .onErrorResumeNext(Single::error);
    }

    /**
     * Retrieves ROT schema information for the specified solution ID and list of schema IDs and subtypes,
     * filtered by a list of primary object types.
     *
     * @param solutionId           The ID of the solution.
     * @param schemaIdsAndSubTypes A list of pairs representing schema IDs and their corresponding subtypes.
     * @param primaryObjectTypes   A list of primary object types used for filtering the schema IDs.
     * @param contextLogger        The context logger for logging.
     * @return A Single emitting a map of schema IDs to ROT schema info, if available.
     */
    @Override
    protected Single<Map<String, TLROTSchemaInfoCache.ROTSchemaInfo>> getROTSchemaInfo(
            String solutionId,
            List<Pair<String, String>> schemaIdsAndSubTypes,
            Set<String> primaryObjectTypes,
            ContextLogger contextLogger) {

        // Filter schemaIdsAndSubTypes based on primaryObjectTypes
        List<Pair<String, String>> filteredSchemaIdsAndSubTypes = schemaIdsAndSubTypes.stream()
                .filter(pair -> primaryObjectTypes.contains(pair.getLeft()))
                .collect(Collectors.toList());

        contextLogger.debug(() ->  "Filtered schemaIdsAndSubTypes: " + filteredSchemaIdsAndSubTypes);

        // Fetch ROT schema info from cache for filtered schema IDs
        return redisClient.init()
                .flatMap(client -> tlrotSchemaInfoCache.getROTSchemaInfo(
                        solutionId, filteredSchemaIdsAndSubTypes, client, contextLogger))
                .onErrorResumeNext(Single::error);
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
                .doOnComplete(() -> contextPack.getContextLogger().debug(() ->
                        "DATA_MESH_PUBLISH: TLDBClientRxImpl: published all facts Successfully"))
                .doOnError(exception ->
                        contextPack.getContextLogger().error("DATA_MESH_PUBLISH: TLDBClientRxImpl:"
                                + " failed to publish facts", exception))
                .ignoreElements()
                .toSingleDefault(contextPack);
    }

    @Override
    protected Single<List<PipelineRequestContext>> sendFactMessagesForBatch(
            List<PipelineRequestContext> pipelineRequestContextList, ContextLogger contextLogger) {
        contextLogger.debug(() -> "DATA_MESH_PUBLISH: TLDBClientRxImpl: publish "
                + pipelineRequestContextList.size() + " facts");
        return Observable.fromIterable(pipelineRequestContextList)
                .flatMapCompletable(context -> {
                    String factId = context.getDataMeshFactMessage().getId();
                    String messageType = ProcessChainUtils.getDatameshFactMessageType(
                            dnpContext.transport().messages());

                    return dnpContext.transport().messages()
                            .publishFact(messageType, context.getDataMeshFactMessage())
                            .doOnError(e -> {
                                tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum
                                        .TOTAL_FAILED_FACT_MESSAGE).increment();
                                contextLogger.error("DATA_MESH_PUBLISH: TLDBClientRxImpl: Failed to publish "
                                        + "fact message, factId: " + factId, e);
                            })
                            .doOnComplete(() -> {
                                contextLogger.debug(() -> "DATA_MESH_PUBLISH: TLDBClientRxImpl: Successfully "
                                        + "published fact message, factId: " + factId);
                                tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum
                                        .TOTAL_SUCCESS_FACT_MESSAGE).increment();
                            })
                            .onErrorResumeNext(exception -> {
                                contextLogger.error("DATA_MESH_PUBLISH: TLDBClientRxImpl: failed to publish fact:{}",
                                        factId, exception);
                                if (wvFactGenerationConfig.skipFailingTxInCaseOfErrors()) {
                                    return Completable.complete();
                                }
                                return Completable.error(new BadRequestException("Failed to publish fact "
                                        + "message and hence failing the transaction", exception));
                            });
                })
                .toSingleDefault(pipelineRequestContextList);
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

    private Completable updateTagsInBatch(List<String> jsons, S3ClientRx s3ClientRx,
                                          Map<String, List<Pair<String, RftFileAttachment>>> rftAttachmentMap,
                                          ContextLogger contextLogger) {
        List<JsonObject> succeededJsonObjects = new ArrayList<>();

        return Completable.defer(() -> Completable.concat(jsons.stream()
                        .map(json -> {

                            JsonObject jsonObject = JsonObject.fromJson(json).get();
                            String id = jsonObject.getString("id");
                            contextLogger.debug(() -> "Updating tags in batch: " + id);
                            try {
                                return updateTags(jsonObject, s3ClientRx, rftAttachmentMap.get(id), contextLogger)
                                        .doOnSuccess(result -> succeededJsonObjects.add(jsonObject))
                                        .ignoreElement()
                                        .onErrorResumeNext(throwable ->
                                                Completable.concat(succeededJsonObjects.stream()
                                                        .map(succeededJson -> {
                                                            String successId = succeededJson.getString("id");
                                                            Map<String,List<Pair<String, RftFileAttachment>>>
                                                                    singleObjectMap = new HashMap<>();
                                                            singleObjectMap.put(id,rftAttachmentMap.get(successId));
                                                            contextLogger.debug(() -> "TLDBClientRxImpl: "
                                                                    + "rolling back Tags for id:" + successId);
                                                            return rollBackTags(s3ClientRx, singleObjectMap.get(id),
                                                                    contextLogger)
                                                                    .ignoreElement()
                                                                    .andThen(Completable.error(throwable));
                                                        }).collect(Collectors.toList())).andThen(Completable
                                                        .error(throwable))
                                        );
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        })
                        .collect(Collectors.toList()))
                .andThen(Completable.complete()));
    }


    private static WriteOptions toWriteOptions(TLDBWriteOptions existingWriteOptions) {
        WriteOptions newWriteOptions = new WriteOptions();
        if (existingWriteOptions != null) {
            newWriteOptions.setCreateIfNotExist(existingWriteOptions.isCreateIfNotExist());
            newWriteOptions.setSkipVerChk(existingWriteOptions.isSkipVerChk());
        }
        return newWriteOptions;
    }

    protected NetworkAdministrationGetTracelinkIdByCompanyResponseV1 getTLID(
            NetworkAdministrationGetTracelinkIdByCompanyV1 request) {
        return dnpContext.transport().events().send("network-administration:get-tracelink-id-by-company:v1",
                "network-administration", request, NetworkAdministrationGetTracelinkIdByCompanyResponseV1.class)
                .doOnSuccess((response) -> getContextLogger().debug(() ->
                        "Successfully fetched TLID for request: " + request + ", " + "response: " + response))
                .onErrorResumeNext((ex) -> {
                    getContextLogger().error("Failed to fetch TLID for request: " + request, ex);
                    return Single.error(ex);
                }).blockingGet();
    }
}