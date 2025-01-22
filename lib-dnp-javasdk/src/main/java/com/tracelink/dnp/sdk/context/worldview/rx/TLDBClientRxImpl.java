package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientBase;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBOperations;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDBWriteOptions;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;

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
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.rollBackTags;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.updateTags;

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

        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        AtomicReference<String> modifiedJson = new AtomicReference<>(ProcessChainUtils
                .injectIdAndOwnerId(json, packContext.getOwnerId(),
                        packContext.getContextLogger()));
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        String jsonBeforeStatusUpdate = modifiedJson.get();
        Pair<String,List<Pair<String, RftFileAttachment>>> attachmentsListWithId = SchemaUtils
                .getAttachmentsMap(
                        getSolutionId(), modifiedJson, tlrotSchemaInfoCache,
                        getContextLogger(), tlCustomizationCache
                );
        JsonObject jsonObjectBeforeUpdate = JsonObject.fromJson(jsonBeforeStatusUpdate).get();
        getContextLogger().debug("insertOne: attachmentsListWithId:{},{}",
                attachmentsListWithId.getLeft(),attachmentsListWithId.getRight());
        try {
            return updateTags(jsonObjectBeforeUpdate,
                    s3ClientRx, attachmentsListWithId.getRight(),getContextLogger())
                    .flatMap(putTagsResults -> {
                        getContextLogger().debug(" putTagsResults: " + putTagsResults);
                        getContextLogger().debug(" going for tldb persistence");
                        return wrapInMetricsSingle(insertOneInternal(modifiedJson.get(), writeContext,
                                        bypassWorkflow()),
                                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_ONE_REQUEST);
                    }).onErrorResumeNext(err -> {
                        getContextLogger().error("Something went wrong while persisting object to TLDB", err);
                        return rollBackTags(s3ClientRx, attachmentsListWithId.getRight(), getContextLogger())
                                .flatMap(rollbackResponse -> Single.error(err));
                    });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext writeContext, boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        AtomicReference<String> modifiedJson = new AtomicReference<>(ProcessChainUtils
                .injectIdAndOwnerId(json, packContext.getOwnerId(),
                        packContext.getContextLogger()));
        getContextLogger().debug(" modified json: " + modifiedJson.get());
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        String jsonBeforeStatusUpdate = modifiedJson.get();
        Pair<String,List<Pair<String, RftFileAttachment>>> attachmentsListWithId = SchemaUtils
                .getAttachmentsMap(
                        getSolutionId(), modifiedJson, tlrotSchemaInfoCache,
                        getContextLogger(), tlCustomizationCache
                );
        getContextLogger().debug(" attachmentsListWithId: " + attachmentsListWithId);
        JsonObject jsonObjectBeforeUpdate = JsonObject.fromJson(jsonBeforeStatusUpdate).get();
        getContextLogger().debug("insertOne: attachmentsListWithId:{},{}",
                attachmentsListWithId.getLeft(),attachmentsListWithId.getRight());
        try {
            getContextLogger().debug(" updating tags for : " + jsonObjectBeforeUpdate);
            return updateTags(jsonObjectBeforeUpdate,
                    s3ClientRx,attachmentsListWithId.getRight(),getContextLogger())
                    .flatMap(putTagsResults -> {
                        getContextLogger().debug(" putTagsResults: " + putTagsResults);
                        getContextLogger().debug(" going for tldb persistence");
                        return wrapInMetricsSingle(insertOneInternal(modifiedJson.get(), writeContext,
                                        bypassWorkflow),
                                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_ONE_REQUEST);
                    }).onErrorResumeNext(err -> {
                        getContextLogger().error("Something went wrong while persisting object to TLDB", err);
                        return rollBackTags(s3ClientRx, attachmentsListWithId.getRight(), getContextLogger())
                                .flatMap(rollbackResponse -> Single.error(err));
                    });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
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
        tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE).increment();
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_TIME)
                .record(() -> dbRx.getOne(key, packContext(readContext)));
    }

    @Override
    public Single<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return wrapInMetricsSingle(dbRx.getOneAfterTransaction(key, dbTxId, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> getOneLatest(String key, ReadContext readContext) {
        return wrapInMetricsSingle(dbRx.getOneLatest(key, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_LATEST_REQUEST);
    }

    @Override
    public Single<ReadResult> getById(String id, Set<String> schemaIds, ReadContext context) {
        return dbRx.getById(id, schemaIds, packContext(context));
    }

    @Override
    public Single<WriteResult> saveOne(String json, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        AtomicReference<String> modifiedJson = new AtomicReference<>(ProcessChainUtils
                .injectIdAndOwnerId(json, packContext.getOwnerId(),
                        packContext.getContextLogger()));
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        getContextLogger().debug(" saveOne: modified json: " + modifiedJson.get());
        String jsonBeforeStatusUpdate = modifiedJson.get();
        Pair<String,List<Pair<String, RftFileAttachment>>> attachmentsListWithId = SchemaUtils
                .getAttachmentsMap(
                        getSolutionId(), modifiedJson, tlrotSchemaInfoCache,
                        getContextLogger(), tlCustomizationCache
                );
        getContextLogger().debug(" saveOne: attachmentsListWithId: " + attachmentsListWithId);

        JsonObject jsonObjectBeforeUpdate = JsonObject.fromJson(jsonBeforeStatusUpdate).get();
        try {
            getContextLogger().debug(" saveOne:jsonObjectBeforeUpdate: " + jsonObjectBeforeUpdate);
            return updateTags(jsonObjectBeforeUpdate,
                    s3ClientRx, attachmentsListWithId.getRight(),getContextLogger())
                    .flatMap(putTagsResults -> {
                        getContextLogger().debug(" saveOne:putTagsResults: " + putTagsResults);
                        getContextLogger().debug(" saveOne:going for tldb persistence");
                        return  wrapInMetricsSingle(saveOne(modifiedJson.get(), writeContext, bypassWorkflow()),
                                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_ONE_REQUEST);
                    }).onErrorResumeNext(err -> {
                        getContextLogger().error("Something went wrong while persisting object to TLDB", err);
                        return rollBackTags(s3ClientRx, attachmentsListWithId.getRight(), getContextLogger())
                                .flatMap(rollbackResponse -> Single.error(err));
                    });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     *
     * @param json json
     * @param writeContext writcontext
     * @param bypassWorkflow bypassworkflow
     * @return WriteResult
     */
    public Single<WriteResult> saveOne(String json, WriteContext writeContext, boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        AtomicReference<String> modifiedJson = new AtomicReference<>(ProcessChainUtils
                .injectIdAndOwnerId(json, packContext.getOwnerId(),
                        packContext.getContextLogger()));
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        String jsonBeforeStatusUpdate = modifiedJson.get();
        getContextLogger().debug(" saveOne:modified json: " + jsonBeforeStatusUpdate);
        Pair<String,List<Pair<String, RftFileAttachment>>> attachmentsListWithId = SchemaUtils
                .getAttachmentsMap(
                        getSolutionId(), modifiedJson, tlrotSchemaInfoCache,
                        getContextLogger(), tlCustomizationCache
                );
        getContextLogger().debug(" saveOne:attachmentsListWithId: " + attachmentsListWithId);
        JsonObject jsonObjectBeforeUpdate = JsonObject.fromJson(jsonBeforeStatusUpdate).get();
        try {
            getContextLogger().debug(" saveOne:jsonObjectBeforeUpdate: " + jsonObjectBeforeUpdate);
            return updateTags(jsonObjectBeforeUpdate,
                    s3ClientRx,attachmentsListWithId.getRight(),getContextLogger())
                    .flatMap(putTagsResults -> {
                        getContextLogger().debug(" putTagsResults: " + putTagsResults);
                        getContextLogger().debug(" going for tldb persistence");
                        return  wrapInMetricsSingle(saveOneInternal(modifiedJson.get(), writeContext, bypassWorkflow),
                                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_ONE_REQUEST);
                    }).onErrorResumeNext(err -> {
                        getContextLogger().error("Something went wrong while persisting object to TLDB", err);
                        return rollBackTags(s3ClientRx, attachmentsListWithId.getRight(), getContextLogger())
                                .flatMap(rollbackResponse -> Single.error(err));
                    });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private Single<WriteResult> saveOneInternal(String modifiedJson, WriteContext writeContext,
                                                boolean bypassWorkflow) {
        CommonConditionV1 condition = new CommonConditionV1();
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
//        String modifiedJson = ProcessChainUtils.injectIdAndOwnerId(json, packContext.getOwnerId(),
//                packContext.getContextLogger());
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
                .andThen(getDataMapWithActonType(FactGenerator.Action.UPDATE, List.of(modifiedJson))
                        .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                                idToOperationMap))
                        .flatMap(ctx -> dbRx.saveOne(modifiedJson, packContext, primaryKeyContextualOwnerIdMap,
                                idToOperationMap))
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
        return wrapInMetricsSingle(dbRx.getByIdAfterTransaction(id, schemaIds, dbTxId, packContext(context)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_BY_ID_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> getByIdLatest(String id, Set<String> schemaIds, ReadContext context) {
        return wrapInMetricsSingle(dbRx.getByIdLatest(id, schemaIds, packContext(context)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_BY_ID_LATEST_REQUEST);
    }

    @Override
    public Single<DeleteResult> deleteOne(String key, WriteContext writeContext) {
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
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        getContextLogger().debug(" insertMany:modifiedJsons:" + modifiedJsons);
        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments = new HashMap<>();
        List<String> updatedJsons = new ArrayList<>();
        modifiedJsons.forEach(modifiedJson -> {
            AtomicReference<String> modifiedJsonAtomic = new AtomicReference<>(modifiedJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), modifiedJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedJsons.add(modifiedJsonAtomic.get());
        });
        getContextLogger().debug(" insertMany:updatedJsons:" + updatedJsons);
        getContextLogger().debug(" insertMany:fileAttachments:" + fileAttachments);
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        return updateTagsInBatch(modifiedJsons,s3ClientRx, fileAttachments,getContextLogger())
                .andThen(wrapInMetricsSingle(insertManyInternal(updatedJsons, writeContext, bypassWorkflow()),
                        TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_MANY_REQUEST));
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext writeContext, boolean bypassWorkflow) {

        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        getContextLogger().debug(" insertMany:modifiedJsons:" + modifiedJsons);
        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments = new HashMap<>();
        List<String> updatedJsons = new ArrayList<>();
        modifiedJsons.forEach(modifiedJson -> {
            AtomicReference<String> modifiedJsonAtomic = new AtomicReference<>(modifiedJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), modifiedJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedJsons.add(modifiedJsonAtomic.get());
        });
        getContextLogger().debug(" insertMany:updatedJsons:" + updatedJsons);
        getContextLogger().debug(" insertMany:fileAttachments:" + fileAttachments);
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        return updateTagsInBatch(modifiedJsons,s3ClientRx, fileAttachments,getContextLogger())
                .andThen(wrapInMetricsSingle(insertManyInternal(updatedJsons, writeContext, bypassWorkflow),
                        TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_MANY_REQUEST));
    }

    private Single<WriteResult> insertManyInternal(List<String> modifiedJsons, WriteContext writeContext,
                                                   boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
//        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
//                packContext.getContextLogger());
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
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        getContextLogger().debug(" saveMany:modifiedJsons:" + modifiedJsons);
        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments = new HashMap<>();
        List<String> updatedJsons = new ArrayList<>();
        modifiedJsons.forEach(modifiedJson -> {
            AtomicReference<String> modifiedJsonAtomic = new AtomicReference<>(modifiedJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), modifiedJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(),tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedJsons.add(modifiedJsonAtomic.get());
        });
        getContextLogger().debug(" saveMany:updatedJsons:" + updatedJsons);
        getContextLogger().debug(" saveMany:fileAttachments:" + fileAttachments);
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        return updateTagsInBatch(modifiedJsons,s3ClientRx, fileAttachments,getContextLogger())
                .andThen(wrapInMetricsSingle(saveManyInternal(updatedJsons, writeContext, bypassWorkflow()),
                        TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_MANY_REQUEST));
    }

    @Override
    public Single<WriteResult> saveMany(List<String> jsons, WriteContext writeContext, boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        List<String> modifiedJsons = ProcessChainUtils.injectIdAndOwnerId(jsons, packContext.getOwnerId(),
                packContext.getContextLogger());
        getContextLogger().debug(" saveMany:modifiedJsons:" + modifiedJsons);
        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments = new HashMap<>();
        List<String> updatedJsons = new ArrayList<>();
        modifiedJsons.forEach(modifiedJson -> {
            AtomicReference<String> modifiedJsonAtomic = new AtomicReference<>(modifiedJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), modifiedJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedJsons.add(modifiedJsonAtomic.get());
        });
        getContextLogger().debug(" saveMany:updatedJsons:" + updatedJsons);
        getContextLogger().debug(" saveMany:fileAttachments:" + fileAttachments);
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        return updateTagsInBatch(modifiedJsons,s3ClientRx, fileAttachments,getContextLogger())
                .andThen(wrapInMetricsSingle(saveManyInternal(updatedJsons, writeContext, bypassWorkflow),
                        TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_MANY_REQUEST));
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
        Map<String,String> idToOperationMap = new HashMap<>();

        return WorldviewWorkflowHelper.bulkProcessWorkflow(dnpContext, bulkOperationHelper)
                .andThen(getDataMapWithActonType(FactGenerator.Action.UPDATE, modifiedJsons))
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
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
        Map<String, String> idToOperationMap = new HashMap<>();
        return getDataMapWithActonType(FactGenerator.Action.DELETE, keys)
                .flatMap(map -> requestProcessorChain(map, packContext, dbRx, primaryKeyContextualOwnerIdMap,
                        idToOperationMap))
                .flatMap(ctx -> dbRx.deleteMany(keys, packContext, primaryKeyContextualOwnerIdMap));
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        WriteBatchImpl tldbWriteBatch = ProcessChainUtils.injectIdAndOwnerIdToBatch(batch, packContext.getOwnerId(),
                packContext.getContextLogger());

        TLDBWriteBatchImpl tldbWriteBatchImpl = (TLDBWriteBatchImpl) tldbWriteBatch.toTLDBWriteBatch();
        TLDBWriteOptions existingWriteOptions = tldbWriteBatchImpl.getTldbWriteOptions();
        WriteOptions newWriteOptions = toWriteOptions(existingWriteOptions);

        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments = new HashMap<>();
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

        List<String> updatedCreateJsonsList = new ArrayList<>();
        createJsonsList.forEach(createJson -> {
            AtomicReference<String> createJsonAtomic = new AtomicReference<>(createJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), createJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(),tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedCreateJsonsList.add(createJsonAtomic.get());

        });

        List<String> updatedUpdateJsonsList = new ArrayList<>();
        updateJsonsList.forEach(updateJson -> {
            AtomicReference<String> updateJsonAtomic = new AtomicReference<>(updateJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), updateJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedUpdateJsonsList.add(updateJsonAtomic.get());
        });

        List<String> updatedSaveJsonsList = new ArrayList<>();
        saveJsonsList.forEach(saveJson -> {
            AtomicReference<String> saveJsonAtomic = new AtomicReference<>(saveJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), saveJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedSaveJsonsList.add(saveJsonAtomic.get());
        });

        getContextLogger().debug(" batchWrite:combinedJsonsList:" + combinedJsonsList);
        getContextLogger().debug(" batchWrite:updatedCreateJsonsList:" + updatedCreateJsonsList);
        getContextLogger().debug(" batchWrite:updatedUpdateJsonsList:" + updatedUpdateJsonsList);
        WriteBatchImpl updatedTldbWriteBatch = new WriteBatchImpl(getContextLogger());
        if (!updateJsonsList.isEmpty()) {
            updatedTldbWriteBatch.update(updatedUpdateJsonsList, newWriteOptions);
        }
        if (!createJsonsList.isEmpty()) {
            updatedTldbWriteBatch.create(updatedCreateJsonsList, newWriteOptions);
        }
        if (!saveJsonsList.isEmpty()) {
            updatedTldbWriteBatch.save(updatedSaveJsonsList, newWriteOptions);
        }
        if (tldbWriteBatch.getJsonMap().containsKey(FactGenerator.Action.DELETE)
                && !tldbWriteBatch.getJsonMap().get(FactGenerator.Action.DELETE).isEmpty()) {
            updatedTldbWriteBatch.delete(tldbWriteBatch.getJsonMap().computeIfAbsent(FactGenerator.Action.DELETE,
                    k -> new ArrayList<>()));
        }
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        getContextLogger().debug(" batchWrite:updatedTldbWriteBatch:" + updatedTldbWriteBatch.getJsonMap());
        return updateTagsInBatch(combinedJsonsList,s3ClientRx, fileAttachments,getContextLogger())
                .andThen(wrapInMetricsSingle(batchWriteInternal(updatedTldbWriteBatch, packContext, bypassWorkflow()),
                        TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_BATCH_WRITE_REQUEST));
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext, boolean bypassWorkflow) {
        TLDBDelegator.WriteContextPack packContext = packContext(writeContext);
        WriteBatchImpl tldbWriteBatch = ProcessChainUtils.injectIdAndOwnerIdToBatch(batch, packContext.getOwnerId(),
                packContext.getContextLogger());

        TLDBWriteBatchImpl tldbWriteBatchImpl = (TLDBWriteBatchImpl) tldbWriteBatch.toTLDBWriteBatch();
        TLDBWriteOptions existingWriteOptions = tldbWriteBatchImpl.getTldbWriteOptions();
        WriteOptions newWriteOptions = toWriteOptions(existingWriteOptions);

        Map<String,List<Pair<String, RftFileAttachment>>> fileAttachments = new HashMap<>();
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

        List<String> updatedCreateJsonsList = new ArrayList<>();
        createJsonsList.forEach(createJson -> {
            AtomicReference<String> createJsonAtomic = new AtomicReference<>(createJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), createJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(),tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedCreateJsonsList.add(createJsonAtomic.get());

        });

        List<String> updatedUpdateJsonsList = new ArrayList<>();
        updateJsonsList.forEach(updateJson -> {
            AtomicReference<String> updateJsonAtomic = new AtomicReference<>(updateJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), updateJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedUpdateJsonsList.add(updateJsonAtomic.get());
        });

        List<String> updatedSaveJsonsList = new ArrayList<>();
        saveJsonsList.forEach(saveJson -> {
            AtomicReference<String> saveJsonAtomic = new AtomicReference<>(saveJson);
            Pair<String,List<Pair<String, RftFileAttachment>>> fileAttachmentsPair = SchemaUtils
                    .getAttachmentsMap(
                            getSolutionId(), saveJsonAtomic, tlrotSchemaInfoCache,
                            getContextLogger(), tlCustomizationCache
                    );
            fileAttachments.put(fileAttachmentsPair.getLeft(), fileAttachmentsPair.getRight());
            updatedSaveJsonsList.add(saveJsonAtomic.get());
        });

        getContextLogger().debug(" batchWrite:combinedJsonsList:" + combinedJsonsList);
        getContextLogger().debug(" batchWrite:updatedCreateJsonsList:" + updatedCreateJsonsList);
        getContextLogger().debug(" batchWrite:updatedUpdateJsonsList:" + updatedUpdateJsonsList);
        WriteBatchImpl updatedTldbWriteBatch = new WriteBatchImpl(getContextLogger());
        if (!updateJsonsList.isEmpty()) {
            updatedTldbWriteBatch.update(updatedUpdateJsonsList, newWriteOptions);
        }
        if (!createJsonsList.isEmpty()) {
            updatedTldbWriteBatch.create(updatedCreateJsonsList, newWriteOptions);
        }
        if (!saveJsonsList.isEmpty()) {
            updatedTldbWriteBatch.save(updatedSaveJsonsList, newWriteOptions);
        }
        if (tldbWriteBatch.getJsonMap().containsKey(FactGenerator.Action.DELETE)
                && !tldbWriteBatch.getJsonMap().get(FactGenerator.Action.DELETE).isEmpty()) {
            updatedTldbWriteBatch.delete(tldbWriteBatch.getJsonMap().computeIfAbsent(FactGenerator.Action.DELETE,
                    k -> new ArrayList<>()));
        }
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) dnpContext.worldview()).getRawS3Client();
        getContextLogger().debug(" batchWrite:updatedTldbWriteBatch:" + updatedTldbWriteBatch.getJsonMap());
        return updateTagsInBatch(combinedJsonsList,s3ClientRx, fileAttachments,getContextLogger())
                .andThen(wrapInMetricsSingle(batchWriteInternal(updatedTldbWriteBatch, packContext, bypassWorkflow),
                        TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_BATCH_WRITE_REQUEST));
    }

    private Single<BatchWriteResult> batchWriteInternal(WriteBatchImpl tldbWriteBatch,
                                                        TLDBDelegator.WriteContextPack packContext,
                                                        boolean bypassWorkflow) {
        dnpContext.log().debug(" batchWriteInternal:tldbWriteBatch:" + tldbWriteBatch.getJsonMap());
        dnpContext.log().debug("Reached Batch Write with byworkflow set to {}", bypassWorkflow);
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
                        idToOperationMap)
                        .map(ctx -> Pair.of(ctx, newMap)))
                .flatMap(pair -> {
                    if (bypassWorkflow) {
                        return Single.just(tldbWriteBatch);
                    } else {
                        return WorldviewWorkflowHelper.populateUpdatedWriteBatchIfExists(dnpContext, pair.getRight(),
                                tldbWriteBatch, dbRx);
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
        return wrapInMetricsSingle(dbRx.getManyAfterTransaction(keys, dbTxId, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_MANY_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> getManyLatest(List<String> keys, ReadContext readContext) {
        return wrapInMetricsSingle(dbRx.getManyLatest(keys, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_MANY_LATEST_REQUEST);
    }

    @Override
    public Single<ReadResult> scan(String lastScanKey, int pageSize, ReadContext readContext) {
        return wrapInMetricsSingle(dbRx.scan(lastScanKey, pageSize, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SCAN_REQUEST);
    }

    @Override
    public Single<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize,
                                                   long dbTxId, ReadContext readContext) {
        return wrapInMetricsSingle(dbRx.scanAfterTransaction(lastScanKey, pageSize, dbTxId, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SCAN_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext readContext) {
        return wrapInMetricsSingle(dbRx.scanLatest(lastScanKey, pageSize, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SCAN_LATEST_REQUEST);
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext readContext) {
        var contextPack = packContext(readContext);
        return getCustomizationSchemasForQuery(dbRx, query,contextPack)
                .flatMap(db -> dbRx.query(query, contextPack));

    }

    @Override
    public Single<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return wrapInMetricsSingle(dbRx.queryAfterTransaction(query, dbTxId, packContext(readContext)),
                TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_QUERY_AFTER_TRANSACTION_REQUEST);
    }

    @Override
    public Single<ReadResult> queryLatest(Query query, ReadContext readContext) {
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

        contextLogger.debug("Filtered schemaIdsAndSubTypes: {}", filteredSchemaIdsAndSubTypes);

        // Fetch ROT schema info from cache for filtered schema IDs
        return redisClient.init()
                .flatMap(client -> tlrotSchemaInfoCache.getROTSchemaInfo(
                        solutionId, filteredSchemaIdsAndSubTypes, client, contextLogger))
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
                                                contextPack.getContextLogger().debug(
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

    private Completable updateTagsInBatch(List<String> jsons, S3ClientRx s3ClientRx,
                                          Map<String, List<Pair<String, RftFileAttachment>>> rftAttachmentMap,
                                          ContextLogger contextLogger) {
        List<JsonObject> succeededJsonObjects = new ArrayList<>();

        return Completable.defer(() -> Completable.concat(jsons.stream()
                        .map(json -> {

                            JsonObject jsonObject = JsonObject.fromJson(json).get();
                            String id = jsonObject.getString("id");
                            contextLogger.debug(" Updating tags in batch: " + id);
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
                                                            contextLogger.debug(" TLDBClientRxImpl: "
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
}