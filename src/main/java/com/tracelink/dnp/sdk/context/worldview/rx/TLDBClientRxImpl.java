package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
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
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.NotUniqueException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.TLDBQueryConverter;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewBatchWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ContextUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.admin.TLDBAdminClientRxImpl;
import com.tracelink.wv.client.api.TLDBAdminClientRx;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDBWriteOptions;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.client.exception.WvDbException;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.client.exception.WvWriteException;
import com.tracelink.wv.common.internal.communication.CommunicationChannelFactory;
import com.tracelink.wv.common.model.misc.ConsistencyMode;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wv.common.util.json.JsonAttributes;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.jetbrains.annotations.NotNull;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKeys;

public class TLDBClientRxImpl implements TLDBClientRx {
    public static final String KEY = "id";
    public static final String DATA = "data";
    private static final String SCHEMA_ID = "schemaId";
    private static final String SCHEMA_CONNECTOR = "#";
    private static final String CONDITION_HANDLER_EVENT = "common:condition:v1";
    private static final String TRANSITION_HANDLER_EVENT = "common:transition:v1";
    private static final String DOCUMENT_NOT_FOUND = "Document not found: ";


    private TLDatabaseRx internalDatabase;

    private String appName;

    private String dbName;

    private String dataspace;

    private Vertx vertx;


    private Map<String, String> topicToSchemaMap = Maps.newHashMap();

    /**
     * Constructor for TLDBClientRxImpl.
     *
     * keep it public for testing purpose
     *
     * @param builder builder of TLDBClientRxImpl
     */
    public TLDBClientRxImpl(Builder builder) {
        appName = builder.appName;
        dbName = builder.dbName;
        dataspace = builder.dataspace;
        vertx = builder.vertx;
    }

    public static Builder builder() {
        return new Builder();
    }

    private Single<TLDatabaseRx> loadSchema(TLDatabaseRx db, ContextLogger logger) {
        if (appName != null) {
            logger.info("loading schemas of app {} to db {}", appName, dbName);
            List<String> schemas =
                    SchemasRepo.getInstance(logger).getListOfTypesAndRelationshipsSchemasForApp(appName);
            if (schemas == null || schemas.isEmpty()) {
                logger.warn("schemas is not found for {}. Will skip schema loading.", appName);
                return Single.just(db);
            } else {
                return insertSchema(db, schemas, logger)
                        .map(writeResults -> {
                            logger.info("Loaded {} schemas to TLDB for app {} in dataspace {}",
                                    schemas.size(), appName, dataspace);
                            return db;
                        })
                        .doOnError(e -> logger.error("error in loading schema for app {} in dataspace {}.",
                                appName, dataspace, e));
            }
        } else {
            logger.warn("appName is not assigned for {}, will skip schema loading.", dbName);
            return Single.just(db);
        }
    }

    /**
     * Initialize the db instance. It will create db if not exist and insert schemas.
     *
     * @param logger logger
     * @return initiated db instance
     */
    public TLDBClientRxImpl initDbInstance(ContextLogger logger) {
        if (internalDatabase == null) {
            TLDBAdminClientRx worldviewClientRx =
                    new TLDBAdminClientRxImpl(new CommunicationChannelFactory(vertx), logger);
            DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                    .setDbName(dbName)
                    .setDataspace(dataspace)
                    .build();
            logger.info("Start TLDB client initialization. DB name is {}.", dbName);
            com.tracelink.wv.common.model.context.WriteContext writeContext =
                    new com.tracelink.wv.common.model.context.WriteContext(logger.createChildLogger());
            internalDatabase = worldviewClientRx.createDbRx(dbConfig, writeContext)
                    .subscribeOn(Schedulers.single())
                    .flatMap(db -> loadSchema(db, logger))
                    .doOnSuccess(item -> logger.info("Completed TLDB client initialization."))
                    .onErrorResumeNext(e -> handleInitDbError(e, logger))
                    .blockingGet();
        }
        return this;
    }

    private Single<TLDatabaseRx> handleInitDbError(Throwable th, ContextLogger logger) {
        logger.error("Failed to initialize TLDB client.", th);
        return toSingleDnpException(th);
    }

    private Single<TLDatabaseRx> getDbInstance(ContextLogger logger) {
        return Try.ofNullable(internalDatabase)
                .mapException(e -> new InternalServerErrorException("Failed to initialize tldb", e))
                .toSingle();
    }

    private Single<WriteResult> insertOneWithDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertOne(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<WriteResult> saveOneWithDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveOne(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<DeleteResult> deleteOneWithDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.deleteOne(toEffectiveKey(params.getLeft()), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewDeleteResultImpl::new)
                .map(res -> (DeleteResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<ReadResult> getOneWithDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.getOne(toEffectiveKey(params.getLeft()), ContextUtils.getChildReadContext(params.getRight()))
                .map(WorldviewReadResultImpl::new)
                .map(res -> (ReadResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<ReadResult> getManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.getMany(toEffectiveKeys(params.getLeft()), ContextUtils.getChildReadContext(params.getRight()))
                .map(WorldviewReadResultImpl::new)
                .map(res -> (ReadResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<WriteResult> insertManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertMany(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<WriteResult> saveManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        TLDBWriteBatch wvWriteBatch = new TLDBWriteBatchImpl();
        return wvWriteBatch.save(params.getLeft(), new TLDBWriteOptions())
                .toSingle()
                .onErrorResumeNext(e -> Single.error(new BadRequestException("client error.", e)))
                .flatMap(batch -> db.saveMany(batch, ContextUtils.getChildWriteContext(params.getRight())))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<DeleteResult> deleteManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        TLDBWriteBatch wvWriteBatch = new TLDBWriteBatchImpl();
        return wvWriteBatch.delete(toEffectiveKeys(params.getLeft()), new TLDBWriteOptions())
                .toSingle()
                .onErrorResumeNext(e -> Single.error(new BadRequestException("client error.", e)))
                .flatMap(batch -> db.saveMany(batch, ContextUtils.getChildWriteContext(params.getRight())))
                .map(WorldviewDeleteResultImpl::new)
                .map(res -> (DeleteResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<BatchWriteResult> batchWriteWithDb(
            TLDatabaseRx db, Pair<WriteBatch, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveMany(((WriteBatchImpl) params.getLeft()).toTLDBWriteBatch(),
                ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewBatchWriteResultImpl::new)
                .map(res -> (BatchWriteResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<ReadResult> scanWithDb(
            TLDatabaseRx db, Pair<Pair<String, Integer>,
            com.tracelink.wv.common.model.context.ReadContext> params) {
        Pair<String, Integer> scanInfo = params.getLeft();
        return db.scan(toEffectiveKey(scanInfo.getLeft()),
                scanInfo.getRight(),
                ContextUtils.getChildReadContext(params.getRight()))
                .map(WorldviewReadResultImpl::new)
                .map(res -> (ReadResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<ReadResult> queryWithDb(TLDatabaseRx db,
                                           Pair<com.tracelink.wv.common.model.query.QueryWithScope,
                                                   com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.query(params.getLeft(), ContextUtils.getChildReadContext(params.getRight()))
                .map(WorldviewReadResultImpl::new)
                .map(res -> (ReadResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private Single<WriteResult> insertSchemaWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertSchema(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBClientRxImpl::toSingleDnpException);
    }

    private static Single toSingleDnpException(Throwable th) {
        DnpException dnpException;
        if (th instanceof DnpException) {
            dnpException = (DnpException) th;
        } else if (th instanceof WvDbException) {
            dnpException = dbExceptionToDnpException((WvDbException) th);
        } else if (th instanceof WvWriteException) {
            dnpException = writeExceptionToDnpException((WvWriteException) th);
        } else if (th instanceof WvReadException) {
            dnpException = readExceptionToDnpException((WvReadException) th);
        } else if (th instanceof WvClientException) {
            dnpException = new InternalServerErrorException("unexpected client error.", th);
        } else {
            dnpException = new InternalServerErrorException("unexpected error.", th);
        }
        return Single.error(dnpException);
    }

    private static DnpException dbExceptionToDnpException(WvDbException ex) {
        DnpException dnpException;
        WvDbException.Code code = ex.getCode() != null ? ex.getCode() : WvDbException.Code.SERVER_OTHERS;
        switch (code) {
            case VALIDATION_ERROR:
                dnpException = new ValidationException(code.name(), ex);
                break;
            case DB_NOT_EXIST:
                dnpException = new NotFoundException(code.name(), ex);
                break;
            case SERVER_BUSY:
                dnpException = new ServiceTemporaryUnavailableException(code.name(), ex);
                break;
            case SERVER_OTHERS:
            default:
                dnpException = new InternalServerErrorException(code.name(), ex);
                break;
        }
        return dnpException;
    }

    private static DnpException writeExceptionToDnpException(WvWriteException ex) {
        DnpException dnpException;
        WvWriteException.Code code = ex.getCode() != null ? ex.getCode() : WvWriteException.Code.UNKNOWN;
        switch (code) {
            case VALIDATION_ERROR:
                dnpException = new ValidationException(code.name(), ex);
                break;
            case NOT_UNIQUE:
                dnpException = new NotUniqueException(code.name(), ex);
                break;
            case SCHEMA_VAL_ERR_CLIENT:
                dnpException = new SchemaValidationException(code.name(), ex);
                break;
            case NOT_FOUND:
                dnpException = new NotFoundException(code.name(), ex);
                break;
            case OPTIMISTIC_LOCK:
                dnpException = new OptimisticLockingException(code.name(), ex);
                break;
            case SERVER_BUSY:
                dnpException = new ServiceTemporaryUnavailableException(code.name(), ex);
                break;
            case SERVER_OTHERS:
            case UNKNOWN:
            default:
                dnpException = new InternalServerErrorException(code.name(), ex);
                break;
        }
        return dnpException;
    }

    private static DnpException readExceptionToDnpException(WvReadException ex) {
        DnpException dnpException;
        WvReadException.Code code = ex.getCode() != null ? ex.getCode() : WvReadException.Code.UNKNOWN;
        switch (code) {
            case VALIDATION_ERROR:
                dnpException = new ValidationException(code.name(), ex);
                break;
            case NOT_FOUND:
                dnpException = new NotFoundException(code.name(), ex);
                break;
            case SERVER_BUSY:
                dnpException = new ServiceTemporaryUnavailableException(code.name(), ex);
                break;
            case SERVER_OTHERS:
            case UNKNOWN:
            default:
                dnpException = new InternalServerErrorException(code.name(), ex);
                break;
        }
        return dnpException;
    }

    @FunctionalInterface
    public interface CheckedAsyncFunction<T, U, V> {
        Single<V> accept(T subject, U params);
    }

    private <T, V, U> Single<V> chainAsync(T subject, U params, CheckedAsyncFunction<T, U, V> fx) {
        return fx.accept(subject, params);
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext context) {
        return insertOne(json, context, false);
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext context, boolean bypassWorkflow) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, writeContext);
        CommonConditionV1 condition = new CommonConditionV1();
        return processWorkflow(json, context, bypassWorkflow, condition)
                .flatMap(valid -> getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::insertOneWithDb)))
                .flatMap(result -> processTransition(condition, bypassWorkflow, context, result))
                .map(Pair::getRight);
    }

    @Override
    public Single<ReadResult> getOne(String key, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<String, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(key, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getOneWithDb));
    }

    @Override
    public Single<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return Single.error(new BadRequestException("getOneAfterTransaction is unsupported."));
    }

    @Override
    public Single<ReadResult> getOneLatest(String key, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<String, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(key, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getOneWithDb));
    }

    @Override
    public Single<WriteResult> saveOne(String json, WriteContext context) {
        return saveOne(json, context, false);
    }

    @Override
    public Single<WriteResult> saveOne(String json, WriteContext context, boolean bypassWorkflow) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, writeContext);
        CommonConditionV1 condition = new CommonConditionV1();
        return processWorkflow(json, context, bypassWorkflow, condition)
                .flatMap(valid -> getDbInstance(writeContext.getLogger()))
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::saveOneWithDb))
                .flatMap(result -> processTransition(condition, bypassWorkflow, context, result))
                .map(Pair::getRight);
    }

    /**
     * Determine if workflows needs to be processed, and handle the conditions if applicable.
     *
     * @param json new object payload
     * @param context write context
     * @param bypassWorkflow true if workflows should be skipped
     * @param condition Condition request to be populated
     * @return true if the transition is valid or no workflow is applicable.
     */
    private Single<Boolean> processWorkflow(String json, WriteContext context, boolean bypassWorkflow,
                                            CommonConditionV1 condition) {
        return (bypassWorkflow ? Single.just(true) : handleWorkflowConditions(json, context, condition))
                .flatMap(isValidTransition -> {
                    if (isValidTransition) {
                        return Single.just(true);
                    } else {
                        return Single.error(new ValidationException("Invalid transition"));
                    }
                });
    }

    /**
     * Triggers workflow pre condition handler.
     *
     * @param json    string representation of the object.
     * @param context context
     * @param condition Condition request to be populated
     * @return Boolean indicating if the transition is valid
     */
    private Single<Boolean> handleWorkflowConditions(String json, WriteContext context,
                                                     CommonConditionV1 condition) {
        return JsonObject.fromJson(json)
                .toSingle()
                .flatMap(newObject -> {
                    Single<Boolean> result = Single.just(true);
                    if (newObject.containsKey(DATA)
                            && newObject.getJsonObject(DATA).containsKey(JsonAttributes.BASE_STATE)) {
                        result = isValidTransition(json, context, newObject, condition);
                    }
                    return result;
                });
    }

    /**
     * Checks if the transition for an object is valid.
     *
     * @param json      string representation of the object.
     * @param context   write context
     * @param newObject json representation of the object.
     * @param condition Condition request to be populated
     * @return Boolean indicating if the transition is valid
     */
    private Single<Boolean> isValidTransition(String json, WriteContext context, JsonObject newObject,
                                              CommonConditionV1 condition) {

        return Try.of(() -> {
                    if (context.getDnpContextRx().isPresent()) {
                        return ReadContext.builder(context.getDnpContextRx().get()).build();
                    } else {
                        throw new ValidationException("dnpContextRx is null");
                    }
                }
            )
                .toSingle()
                .flatMap(readContext -> readObject(getPrimaryKey(newObject), readContext))
                .flatMap(jsonString -> {
                    String existingJson = jsonString;
                    if (jsonString.contains(DOCUMENT_NOT_FOUND)) {
                        existingJson = getBeginStateJson();
                    }
                    return JsonObject.fromJson(existingJson).toSingle();
                })
                .flatMap(existingObject -> invokeConditionHandler(json, context, newObject, existingObject, condition));
    }

    /**
     * Invokes the condition handler to validate transition.
     *
     * @param json           string representation of the object.
     * @param context        write context
     * @param newObject      json representation of the object
     * @param existingObject pair of existing base and sub states.
     * @param condition      Condition request to be populated (must not be null)
     * @return Boolean indicating if the transition is valid
     */
    private Single<Boolean> invokeConditionHandler(String json, WriteContext context,
                                                   JsonObject newObject,
                                                   JsonObject existingObject,
                                                   CommonConditionV1 condition) {
        //The information in this request will be necessary for the transition to avoid repeating another read and
        //comparison validation later, so it is assigned to the variable passed in by 'saveOne' and 'insertOne'.
        condition.withId(newObject.getString(KEY))
                .withData(new Data()
                        .withObjectType(newObject.getString(JsonAttributes.OBJECT_TYPE))
                        .withPayloadRef(json)
                        .withToState(new WorkflowState()
                                //TODO: extract the state from inner data in 'getConditionState', handle exceptions
                                .withBaseState(getConditionState(newObject, JsonAttributes.BASE_STATE))
                                .withSubState(getConditionState(newObject, JsonAttributes.SUB_STATE)))
                        .withFromState(new WorkflowState()
                                .withBaseState(getConditionState(existingObject, JsonAttributes.BASE_STATE))
                                .withSubState(getConditionState(existingObject, JsonAttributes.SUB_STATE))));
        Single<Boolean> result = Single.just(true);
        if (!condition.getData().getFromState().equals(condition.getData().getToState())) {
            result = Single.just(context.getDnpContextRx())
                    .flatMap(dnpContextRx -> {
                        if (dnpContextRx.isPresent()) {
                            context.getDnpContextRx().get().log().debug(
                                    "Workflow TLDBClientRxImpl invoking the condition handler");
                            return dnpContextRx.get().transport().events()
                                    .send(CONDITION_HANDLER_EVENT, condition, CommonConditionResponseV1.class);
                        } else {
                            return Single.error(new ValidationException("dnpContextRx is null"));
                        }
                    })
                    .map(response -> response.getData().getIsConditionSuccess());
        }
        return result;
    }

    /**
     * If an object successfully saves a state change, trigger the transition aspect of workflow.
     *
     * @param result         new object payload
     * @param context        write context
     * @param bypassWorkflow true if workflows should be skipped
     * @param condition      Condition request to be populated
     * @return Status of the transition and write result
     */
    private Single<Pair<Boolean, WriteResult>> processTransition(CommonConditionV1 condition, boolean bypassWorkflow,
                                                                 WriteContext context, WriteResult result) {
        return !shouldProcessTransition(condition, bypassWorkflow) ? Single.just(Pair.of(true, result))
                : invokeTransitionHandler(condition, context, result);
    }

    /**
     * Sent event to CommonTransitionEventHandler to delegate the transition.
     *
     * @param result         new object payload
     * @param context        write context
     * @param condition      Condition request to be populated
     * @return Status of the transition and write result
     */
    private Single<Pair<Boolean, WriteResult>> invokeTransitionHandler(CommonConditionV1 condition,
                                                                       WriteContext context,
                                                                       WriteResult result) {
        CommonTransitionV1 transition = new CommonTransitionV1()
                .withId(condition.getId())
                .withData(new com.tracelink.dnp.pojos.common.transitionv1.Data()
                        .withObjectType(condition.getData().getObjectType())
                        .withPayloadRef(condition.getData().getPayloadRef())
                        .withToState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState()
                                .withBaseState(condition.getData().getFromState().getBaseState())
                                .withSubState(condition.getData().getFromState().getSubState()))
                        .withFromState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState()
                                .withBaseState(condition.getData().getToState().getBaseState())
                                .withSubState(condition.getData().getToState().getSubState())));
        return Single.just(context.getDnpContextRx())
                .flatMap(dnpContextRx -> {
                    if (dnpContextRx.isPresent()) {
                        context.getDnpContextRx().get().log().debug(
                                "Workflow TLDBClientRxImpl invoking the transition  handler");
                        return dnpContextRx.get().transport().events()
                                .send(TRANSITION_HANDLER_EVENT, transition, CommonTransitionResponseV1.class);
                    } else {
                        return Single.error(new ValidationException("dnpContextRx is null"));
                    }
                })
                .flatMap(response -> {
                    if (response.getData().getIsTransitionSuccess()) {
                        return Single.just(Pair.of(true, result));
                    } else {
                        return Single.error(new ValidationException("TLDB Write succeeded, but transition failed."));
                    }
                });
    }

    /**
     * Check if a transition should be processed for this event.
     *
     * @param condition populated event signifies transition, blank event signifies ignore transition.
     * @param bypassWorkflow true to ignore workflow operations
     * @return true if transition should not be triggered.
     */
    private boolean shouldProcessTransition(CommonConditionV1 condition, boolean bypassWorkflow) {
        return !bypassWorkflow && StringUtils.isNotEmpty(condition.getId())
                && !condition.getData().getFromState().equals(condition.getData().getToState());
    }

    @NotNull
    private String getPrimaryKey(JsonObject newObject) {
        return newObject.getString(SCHEMA_ID) + SCHEMA_CONNECTOR + newObject.getString(KEY);
    }

    private String getConditionState(JsonObject jsonObject, String key) {
        return jsonObject.getJsonObject("data").getString(key);
    }


    private Single<String> readObject(String primaryKey, ReadContext readContext) {
        return getOne(primaryKey, readContext)
                .map(readResult -> readResult.documents().stream().findFirst())
                .map(Optional::get)
                .map(ReadResultEntry::payload)
                .map(Optional::get)
                .onErrorResumeNext(ex -> Single.just(DOCUMENT_NOT_FOUND + primaryKey));
    }

    @Override
    public Single<DeleteResult> deleteOne(String key, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(key, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::deleteOneWithDb));
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::insertManyWithDb));
    }

    private Single<WriteResult> insertSchema(TLDatabaseRx db, List<String> schemas, ContextLogger logger) {
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(schemas,
                new com.tracelink.wv.common.model.context.WriteContext(logger));
        return insertSchemaWithDb(db, params);
    }

    /**
     * Insert Schemas with worldview api.
     * <p>
     * "Admin" method, not used by users.
     *
     * @param schemas to be inserted
     * @param logger  logger received
     * @return WriteResult from insertSchema
     */
    public Single<WriteResult> insertSchema(List<String> schemas, ContextLogger logger) {
        return insertSchema(internalDatabase, schemas, logger);
    }

    @Override
    public Single<WriteResult> saveMany(List<String> jsons, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::saveManyWithDb));
    }

    @Override
    public Single<DeleteResult> deleteMany(List<String> keys, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(keys, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::deleteManyWithDb));
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<WriteBatch, com.tracelink.wv.common.model.context.WriteContext> params =
                Pair.of(batch, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::batchWriteWithDb));
    }

    @Override
    public Single<ReadResult> getMany(List<String> keys, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(keys, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getManyWithDb));
    }

    @Override
    public Single<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return Single.error(new BadRequestException("getManyAfterTransaction is unsupported."));
    }

    @Override
    public Single<ReadResult> getManyLatest(List<String> keys, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(keys, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getManyWithDb));
    }

    @Override
    public Single<ReadResult> scan(String lastScanKey, int pageSize, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<Pair<String, Integer>, com.tracelink.wv.common.model.context.ReadContext> params =
                Pair.of(Pair.of(lastScanKey, pageSize), readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::scanWithDb));
    }

    @Override
    public Single<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize,
                                                   int dbTxId, ReadContext readContext) {
        return Single.error(new BadRequestException("scanAfterTransaction is unsupported."));
    }

    @Override
    public Single<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<Pair<String, Integer>, com.tracelink.wv.common.model.context.ReadContext> params =
                Pair.of(Pair.of(lastScanKey, pageSize), readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::scanWithDb));
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext context) {
        // TODO: use thread pool
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);
        return sendQuery(query, readContext);
    }

    @Override
    public Single<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return Single.error(new BadRequestException("queryAfterTransaction is unsupported."));
    }

    @Override
    public Single<ReadResult> queryLatest(Query query, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);
        return sendQuery(query, readContext);
    }

    private Single<ReadResult> sendQuery(Query query, com.tracelink.wv.common.model.context.ReadContext context) {
        return getDbInstance(context.getLogger())
                .flatMap(
                        database -> TLDBQueryConverter.toWorldviewQueryWithScope(query)
                                .map(qws -> Pair.of(qws, context))
                                .mapException(e -> new ValidationException("Bad query content.", e))
                                .toSingle()
                                .flatMap(params -> chainAsync(database, params, this::queryWithDb))
                );
    }

    @Override
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl();
    }

    public static class Builder {
        private String appName;
        private String dbName;
        private String dataspace;
        private Vertx vertx;

        public Builder() {}

        public Builder withAppName(String val) {
            appName = val;
            return this;
        }

        public Builder withDbName(String val) {
            dbName = val;
            return this;
        }

        public Builder withDataspace(String val) {
            dataspace = val;
            return this;
        }

        public Builder withVertx(Vertx val) {
            vertx = val;
            return this;
        }

        /**
         * Build the tldb client
         *
         * @return tldb client
         */
        public TLDBClientRxImpl build() {
            return new TLDBClientRxImpl(this);
        }
    }

    /**
     * If an object doesn't exist, the system needs to be able to parse a Begin state.
     * TODO Update this reference to the base object schema once that change is live
     *
     * @return begin state json
     */
    private String getBeginStateJson() {
        return "{\n"
                + "    \"data\": {\n"
                + "        \"testBaseState\": \"Begin\",\n"
                + "        \"testSubState\": \"Begin\"\n"
                + "    }\n"
                + "}";
    }
}
