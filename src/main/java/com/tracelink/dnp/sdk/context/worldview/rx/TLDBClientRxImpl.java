package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.TLDBContext;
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
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.NotUniqueException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientsCache;
import com.tracelink.dnp.sdk.context.worldview.TLDBQueryConverter;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewBatchWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ContextUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.WorldviewClientRx;
import com.tracelink.wv.client.api.WorldviewDatabase;
import com.tracelink.wv.client.api.WorldviewWriteBatch;
import com.tracelink.wv.client.api.WorldviewWriteOptions;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.client.exception.WvWriteException;

import com.tracelink.wv.client.impl.WorldviewClientLogicalRxImpl;
import com.tracelink.wv.client.impl.WorldviewWriteBatchImpl;
import com.tracelink.wv.common.internal.communication.CommunicationChannelFactory;
import com.tracelink.wv.common.model.misc.ConsistencyMode;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKeys;

public class TLDBClientRxImpl implements TLDBClientRx {

    private WorldviewDatabase internalDatabase;

    private String appName;

    private String dbName;

    private String dataspace;

    private ContextLogger contextLogger;

    private Vertx vertx;

    private Map<String, String> topicToSchemaMap = Maps.newHashMap();

    /**
     * Constructor for DefaultDatabase
     *
     * @param vertx pass the vertx context
     */
    public TLDBClientRxImpl(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Initialize the database.
     *
     * @param dbName of the database
     * @return a Worldview database
     */
    public TLDBClientRxImpl withDB(String dbName) {
        this.dbName = dbName;
        return this;
    }

    /**
     * provided app name for schema loading
     *
     * @param appName application name
     * @return a Worldview database
     */
    public TLDBClientRxImpl withAppName(String appName) {
        this.appName = appName;
        return this;
    }

    /**
     * provide data space name
     *
     * @param dataspace data space name
     * @return a Worldview database
     */
    public TLDBClientRxImpl withDSName(String dataspace) {
        this.dataspace = dataspace;
        return this;
    }

    private Single<Try<WorldviewDatabase>> createInternalDb(ContextLogger logger) {
        return Single.just(Try.ofNullable(internalDatabase))
                .map(ob -> {
                    if (internalDatabase == null) {
                        WorldviewClientRx worldviewClientRx =
                                new WorldviewClientLogicalRxImpl(new CommunicationChannelFactory(vertx), contextLogger);
                        DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                                .setDbName(dbName)
                                .setDataspace(dataspace)
                                .build();
                        contextLogger.info("Worldview initialization. DB name is {}.", dbName);
                        com.tracelink.wv.common.model.context.WriteContext writeContext =
                                new com.tracelink.wv.common.model.context.WriteContext(logger);
                        // please be careful with blockingGet(), this is a special case to use it here.
                        // this may be a temporary solution to make sure only 1 thread run create db
                        // TODO find solution to replace blockingGet
                        this.internalDatabase = worldviewClientRx.createDb(dbConfig, writeContext).blockingGet();
                        this.loadSchema(logger);
                    }
                    return internalDatabase;
                })
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .subscribeOn(Schedulers.single());
    }

    private Single<Try<String>> deleteInternalDb(ContextLogger logger) {
        contextLogger.info("Worldview initialization. DB name is {}.", dbName);
        WorldviewClientRx worldviewClientRx =
                new WorldviewClientLogicalRxImpl(new CommunicationChannelFactory(vertx), contextLogger);
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(logger.createChildLogger());
        return worldviewClientRx.deleteDataspace(dataspace, writeContext)
                .doOnSuccess(dsName -> TLDBClientsRxCache.getInstance().removeClientsWithDataspace(dataspace))
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure);
    }

    private Single<WorldviewDatabase> loadSchema(ContextLogger logger) {
        if (appName != null) {
            contextLogger.info("loading schemas of app {} to db {}", appName, dbName);
            List<String> schemas =
                    SchemasRepo.getInstance(contextLogger).getListOfTypesAndRelationshipsSchemasForApp(appName);
            return insertSchema(schemas)
                    .map(writeResults -> internalDatabase)
                    .doOnError(e -> contextLogger.error("error on loading schema.", e));
        } else {
            contextLogger.warn("appName is not assigned for {}, will ignore schema loading.", dbName);
            return Single.just(internalDatabase);
        }
    }

    private Single<Try<WorldviewDatabase>> getDbInstance(ContextLogger logger) {
        return Optional.ofNullable(internalDatabase)
                .map(Try::success)
                .map(Single::just)
                .orElseGet(() -> createInternalDb(logger));
    }

    private Single<Try<WriteResult>> insertOneWithDb(
            WorldviewDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertOne(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> saveOneWithDb(
            WorldviewDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveOne(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<DeleteResult>> deleteOneWithDb(
            WorldviewDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.deleteOne(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewDeleteResultImpl::new)
                        .map(r -> (DeleteResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> getOneWithDb(
            WorldviewDatabase db, Pair<String, com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.getOne(params.getLeft(), ContextUtils.getChildReadContext(params.getRight()))
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> getManyWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.getMany(params.getLeft(), ContextUtils.getChildReadContext(params.getRight()))
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> insertManyWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertMany(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> saveManyWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        WorldviewWriteBatch wvWriteBatch = new WorldviewWriteBatchImpl();
        Try<WorldviewWriteBatch> wvWriteBatchTry = wvWriteBatch.save(params.getLeft(), new WorldviewWriteOptions());
        if (wvWriteBatchTry.isFailure()) {
            return Single.just(Try.failure(new BadRequestException("client error.", wvWriteBatchTry.getCause())));
        } else {
            return db.saveMany(wvWriteBatchTry.get(), ContextUtils.getChildWriteContext(params.getRight()))
                    .map(res -> res.map(WorldviewWriteResultImpl::new)
                            .map(r -> (WriteResult) r)
                            .mapException(TLDBClientRxImpl::toDnpException)
                    );
        }
    }

    private Single<Try<DeleteResult>> deleteManyWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        WorldviewWriteBatch wvWriteBatch = new WorldviewWriteBatchImpl();
        Try<WorldviewWriteBatch> wvWriteBatchTry = wvWriteBatch.delete(params.getLeft(), new WorldviewWriteOptions());
        if (wvWriteBatchTry.isFailure()) {
            return Single.just(Try.failure(new BadRequestException("client error.", wvWriteBatchTry.getCause())));
        } else {
            return db.saveMany(wvWriteBatchTry.get(), ContextUtils.getChildWriteContext(params.getRight()))
                    .map(res -> res.map(WorldviewDeleteResultImpl::new)
                            .map(r -> (DeleteResult) r)
                            .mapException(TLDBClientRxImpl::toDnpException)
                    );
        }
    }

    private Single<Try<BatchWriteResult>> batchWriteWithDb(
            WorldviewDatabase db,
            Pair<WorldviewWriteBatch,
                    com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveMany(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewBatchWriteResultImpl::new)
                        .map(r -> (BatchWriteResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> scanWithDb(
            WorldviewDatabase db, Pair<Pair<String, Integer>,
            com.tracelink.wv.common.model.context.ReadContext> params) {
        Pair<String, Integer> scanInfo = params.getLeft();
        return db.scan(scanInfo.getLeft(), scanInfo.getRight(), ContextUtils.getChildReadContext(params.getRight()))
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> queryWithDb(WorldviewDatabase db,
                                                Pair<com.tracelink.wv.common.model.query.QueryWithScope,
                                                        com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.query(params.getLeft(), ContextUtils.getChildReadContext(params.getRight()))
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> insertSchemaWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertSchema(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(TLDBClientRxImpl::toDnpException)
                );
    }

    private static DnpException toDnpException(Throwable th) {
        DnpException dnpException;
        if (th instanceof WvWriteException) {
            dnpException = writeExceptionToDnpException((WvWriteException) th);
        } else if (th instanceof WvReadException) {
            dnpException = readExceptionToDnpException((WvReadException) th);
        } else if (th instanceof WvClientException) {
            dnpException = new BadRequestException("client error.", th);
        } else {
            dnpException = new InternalServerErrorException("unexpected error.", th);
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
        Single<Try<V>> accept(T subject, U params);
    }

    private <T, V, U> Single<Try<V>> chainAsync(Try<T> tryObj, U params, CheckedAsyncFunction<T, U, V> fx) {
        return tryObj
                .map(obj -> fx.accept(obj, params))
                .getOrElseGet(e -> Single.just(Try.failure(e)));
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.WriteContext childContext =
                ContextUtils.getChildWriteContext(writeContext);
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::insertOneWithDb))
                .map(Try::get);
    }

    @Override
    public Single<ReadResult> getOne(String key, ReadContext context) {
        key = toEffectiveKey(key);
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.ReadContext childContext =
                ContextUtils.getChildReadContext(readContext);
        childContext.setKeyOnly(context.isKeyOnly());
        childContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<String, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(key, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getOneWithDb))
                .map(Try::get);
    }

    @Override
    public Single<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return Single.error(new BadRequestException("getOneAfterTransaction is unsupported."));
    }

    @Override
    public Single<ReadResult> getOneLatest(String key, ReadContext context) {
        key = toEffectiveKey(key);
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.ReadContext childContext =
                ContextUtils.getChildReadContext(readContext);
        childContext.setKeyOnly(context.isKeyOnly());
        childContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<String, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(key, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getOneWithDb))
                .map(Try::get);
    }

    @Override
    public Single<WriteResult> saveOne(String json, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.WriteContext childContext =
                ContextUtils.getChildWriteContext(writeContext);
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::saveOneWithDb))
                .map(Try::get);
    }

    @Override
    public Single<DeleteResult> deleteOne(String key, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.WriteContext childContext =
                ContextUtils.getChildWriteContext(writeContext);
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(key, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::deleteOneWithDb))
                .map(Try::get);
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.WriteContext childContext =
                ContextUtils.getChildWriteContext(writeContext);
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::insertManyWithDb))
                .map(Try::get);
    }

    /**
     * Insert Schemas with worldview api.
     *
     * "Admin" method, not used by users.
     *
     * @param schemas to be inserted
     * @return WriteResult from insertSchema
     */
    public Single<Try<WriteResult>> insertSchema(List<String> schemas) {
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(schemas,
                ContextUtils.getChildWriteContext());
        // internalDatabase must be ready before this call
        return insertSchemaWithDb(internalDatabase, params);
    }

    @Override
    public Single<WriteResult> saveMany(List<String> jsons, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.WriteContext childContext =
                ContextUtils.getChildWriteContext(writeContext);
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::saveManyWithDb))
                .map(Try::get);
    }

    @Override
    public Single<DeleteResult> deleteMany(List<String> keys, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.WriteContext childContext =
                ContextUtils.getChildWriteContext(writeContext);
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(keys, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::deleteManyWithDb))
                .map(Try::get);
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        WorldviewWriteBatch wvBatch = ((WriteBatchImpl) batch).toWorldviewWriteBatch();
        com.tracelink.wv.common.model.context.WriteContext childContext =
                ContextUtils.getChildWriteContext(writeContext);
        Pair<WorldviewWriteBatch, com.tracelink.wv.common.model.context.WriteContext> params =
                Pair.of(wvBatch, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::batchWriteWithDb))
                .map(Try::get);
    }

    @Override
    public Single<ReadResult> getMany(List<String> keys, ReadContext context) {
        keys = toEffectiveKeys(keys);
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.ReadContext childContext =
                ContextUtils.getChildReadContext(readContext);
        childContext.setKeyOnly(context.isKeyOnly());
        childContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(keys, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getManyWithDb))
                .map(Try::get);
    }

    @Override
    public Single<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return Single.error(new BadRequestException("getManyAfterTransaction is unsupported."));
    }

    @Override
    public Single<ReadResult> getManyLatest(List<String> keys, ReadContext context) {
        keys = toEffectiveKeys(keys);
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.ReadContext childContext =
                ContextUtils.getChildReadContext(readContext);
        childContext.setKeyOnly(context.isKeyOnly());
        childContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(keys, childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getManyWithDb))
                .map(Try::get);
    }

    @Override
    public Single<ReadResult> scan(String lastScanKey, int pageSize, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.ReadContext childContext =
                ContextUtils.getChildReadContext(readContext);
        childContext.setKeyOnly(context.isKeyOnly());
        childContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<Pair<String, Integer>, com.tracelink.wv.common.model.context.ReadContext> params =
                Pair.of(Pair.of(lastScanKey, pageSize), childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::scanWithDb))
                .map(Try::get);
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
        com.tracelink.wv.common.model.context.ReadContext childContext =
                ContextUtils.getChildReadContext(readContext);
        childContext.setKeyOnly(context.isKeyOnly());
        childContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<Pair<String, Integer>, com.tracelink.wv.common.model.context.ReadContext> params =
                Pair.of(Pair.of(lastScanKey, pageSize), childContext);
        return getDbInstance(childContext.getLogger())
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::scanWithDb))
                .map(Try::get);
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext context) {
        // TODO: use thread pool
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.ReadContext childContext =
                ContextUtils.getChildReadContext(readContext);
        childContext.setKeyOnly(context.isKeyOnly());
        childContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        return TLDBQueryConverter.toWorldviewQueryWithScope(query)
                .map(qws -> Pair.of(qws, childContext))
                .mapException(e -> new ValidationException("Bad query content.", e))
                .map(
                        params -> getDbInstance(childContext.getLogger())
                                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::queryWithDb)))
                .getOrElseGet(e -> Single.just(Try.failure(e)))
                .map(Try::get);
    }

    @Override
    public Single<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return Single.error(new BadRequestException("queryAfterTransaction is unsupported."));
    }

    @Override
    public Single<ReadResult> queryLatest(Query query, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(context.getContextLogger());
        com.tracelink.wv.common.model.context.ReadContext childContext =
                ContextUtils.getChildReadContext(readContext);
        childContext.setKeyOnly(context.isKeyOnly());
        childContext.setConsistencyMode(ConsistencyMode.LATEST);

        return TLDBQueryConverter.toWorldviewQueryWithScope(query)
                .map(qws -> Pair.of(qws, childContext))
                .mapException(e -> new ValidationException("Bad query content.", e))
                .map(
                        params -> getDbInstance(childContext.getLogger())
                                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::queryWithDb)))
                .getOrElseGet(e -> Single.just(Try.failure(e)))
                .map(Try::get);
    }

    @Override
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl();
    }

}
