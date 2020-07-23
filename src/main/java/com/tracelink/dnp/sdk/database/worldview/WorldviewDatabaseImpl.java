package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.api.database.context.ReadContext;
import com.tracelink.dnp.api.database.context.WriteContext;
import com.tracelink.dnp.api.database.query.Query;
import com.tracelink.dnp.api.database.request.WriteBatch;
import com.tracelink.dnp.api.database.result.BatchWriteResult;
import com.tracelink.dnp.api.database.result.DeleteResult;
import com.tracelink.dnp.api.database.result.ReadResult;
import com.tracelink.dnp.api.database.result.WriteResult;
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
import com.tracelink.dnp.sdk.context.worldview.utils.ContextUtils;
import com.tracelink.dnp.sdk.database.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewBatchWriteResultImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.admin.TLDBAdminClientRxImpl;
import com.tracelink.wv.client.api.TLDBAdminClientRx;
import com.tracelink.wv.client.api.TLDatabase;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDBWriteOptions;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.client.exception.WvDbException;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.client.exception.WvWriteException;
import com.tracelink.wv.common.internal.communication.CommunicationChannelFactory;
import com.tracelink.wv.common.model.misc.ConsistencyMode;
import com.tracelink.wv.common.model.query.QueryWithScope;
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

@Deprecated
public class WorldviewDatabaseImpl implements Database {

    private TLDatabase internalDatabase;

    private String appName;

    private String dbName;

    private String dataspace;

    private Vertx vertx;

    private Map<String, String> topicToSchemaMap = Maps.newHashMap();

    private ContextLogger contextLogger;

    /**
     * Constructor for DefaultDatabase
     *
     * @param vertx pass the vertx context
     */
    public WorldviewDatabaseImpl(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Initialize the database.
     *
     * @param dbName of the database
     * @return a Worldview database
     */
    public WorldviewDatabaseImpl withDB(String dbName) {
        this.dbName = dbName;
        return this;
    }

    /**
     * provided app name for schema loading
     *
     * @param appName application name
     * @return a Worldview database
     */
    public WorldviewDatabaseImpl withAppName(String appName) {
        this.appName = appName;
        return this;
    }

    public WorldviewDatabaseImpl withContextLogger(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
        return this;
    }

    /**
     * provide data space name
     *
     * @param dataspace data space name
     * @return a Worldview database
     */
    public WorldviewDatabaseImpl withDSName(String dataspace) {
        this.dataspace = dataspace;
        return this;
    }

    private Single<Try<TLDatabase>> createInternalDb() {
        return Single.just(Try.ofNullable(internalDatabase))
                .observeOn(Schedulers.single())
                .map(ob -> {
                    if (internalDatabase == null) {
                        TLDBAdminClientRx worldviewClientRx =
                                new TLDBAdminClientRxImpl(new CommunicationChannelFactory(vertx), contextLogger);
                        DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                                .setDbName(dbName)
                                .setDataspace(dataspace)
                                .build();
                        contextLogger.info("Start TLDB client initialization. DB name is {}.", dbName);
                        // please be careful with blockingGet(), this is a special case to use it here.
                        // this may be a temporary solution to make sure only 1 thread run create db
                        // TODO find solution to replace blockingGet
                        internalDatabase = worldviewClientRx.createDb(dbConfig, ContextUtils.getChildWriteContext())
                                .flatMap(this::loadSchema)
                                .blockingGet();
                        contextLogger.info("Completed TLDB client initialization.");
                    }
                    return internalDatabase;
                })
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure);
    }

    private Single<Try<String>> deleteInternalDb() {
        contextLogger.info("Worldview initialization. DB name is {}.", dbName);
        TLDBAdminClientRx worldviewClientRx =
                new TLDBAdminClientRxImpl(new CommunicationChannelFactory(vertx), contextLogger);
        return worldviewClientRx.deleteDataspace(dataspace, ContextUtils.getChildWriteContext())
                .doOnSuccess(dsName -> WorldviewClientsCache.getInstance().removeWvClientsWithDataspace(dataspace))
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure);
    }

    private Single<TLDatabase> loadSchema(TLDatabase db) {
        if (appName != null) {
            List<String> schemas = SchemasRepo.getInstance(contextLogger)
                    .getListOfTypesAndRelationshipsSchemasForApp(appName);
            if (schemas == null || schemas.isEmpty()) {
                contextLogger.warn("schemas is not found for {}. Will skip schema loading.", appName);
                return Single.just(db);
            } else {
                return insertSchema(db, schemas)
                        // propagate the exception from Try to Single
                        .map(Try::get)
                        .map(writeResults -> {
                            contextLogger.info("Loaded {} schemas to TLDB for app {} in dataspace {}",
                                    schemas.size(), appName, dataspace);
                            return db;
                        })
                        .doOnError(e -> contextLogger.error("error in loading schema for app {} in dataspace {}.",
                                appName, dataspace, e));
            }
        } else {
            contextLogger.warn("appName is not assigned for {}, will skip schema loading.", dbName);
            return Single.just(db);
        }
    }

    private Single<Try<TLDatabase>> getDbInstance() {
        return Optional.ofNullable(internalDatabase)
                .map(Try::success)
                .map(Single::just)
                .orElseGet(this::createInternalDb);
    }

    private Single<Try<WriteResult>> insertOneWithDb(
            TLDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertOne(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> saveOneWithDb(
            TLDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveOne(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<DeleteResult>> deleteOneWithDb(
            TLDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.deleteOne(toEffectiveKey(params.getLeft()), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewDeleteResultImpl::new)
                        .map(r -> (DeleteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> getOneWithDb(
            TLDatabase db, Pair<String, com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.getOne(toEffectiveKey(params.getLeft()), ContextUtils.getChildReadContext(params.getRight()))
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> getManyWithDb(
            TLDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.getMany(toEffectiveKeys(params.getLeft()), ContextUtils.getChildReadContext(params.getRight()))
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> insertManyWithDb(
            TLDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertMany(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> saveManyWithDb(
            TLDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        TLDBWriteBatch wvWriteBatch = new TLDBWriteBatchImpl();
        return wvWriteBatch.save(params.getLeft(), new TLDBWriteOptions())
                .toSingle()
                .flatMap(batch -> db.saveMany(batch, ContextUtils.getChildWriteContext(params.getRight())))
                .map(
                        res -> res.map(WorldviewWriteResultImpl::new)
                                .map(r -> (WriteResult) r)
                                .mapException(WorldviewDatabaseImpl::toDnpException)
                )
                // TLDB client has mapped all single error into Try. So this error is from TLDBWriteBatch.
                .onErrorResumeNext(e -> Single.just(Try.failure(new BadRequestException("client error.", e))));
    }

    private Single<Try<DeleteResult>> deleteManyWithDb(
            TLDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        TLDBWriteBatch wvWriteBatch = new TLDBWriteBatchImpl();
        return wvWriteBatch.delete(toEffectiveKeys(params.getLeft()), new TLDBWriteOptions())
                .toSingle()
                .flatMap(batch -> db.saveMany(batch, ContextUtils.getChildWriteContext(params.getRight())))
                .map(
                        res -> res.map(WorldviewDeleteResultImpl::new)
                                .map(r -> (DeleteResult) r)
                                .mapException(WorldviewDatabaseImpl::toDnpException)
                )
                // TLDB client has mapped all single error into Try. So this error is from TLDBWriteBatch.
                .onErrorResumeNext(e -> Single.just(Try.failure(new BadRequestException("client error.", e))));
    }

    private Single<Try<BatchWriteResult>> batchWriteWithDb(TLDatabase db,
                            Pair<WriteBatch, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveMany(((WriteBatchImpl) params.getLeft()).toTLDBWriteBatch(),
                            ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewBatchWriteResultImpl::new)
                        .map(r -> (BatchWriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> scanWithDb(
            TLDatabase db, Pair<Pair<String, Integer>,
            com.tracelink.wv.common.model.context.ReadContext> params) {
        Pair<String, Integer> scanInfo = params.getLeft();
        return db.scan(toEffectiveKey(scanInfo.getLeft()),
                        scanInfo.getRight(),
                        ContextUtils.getChildReadContext(params.getRight()))
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> queryWithDb(TLDatabase db,
                                                Pair<com.tracelink.wv.common.model.query.QueryWithScope,
                                                        com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.query(params.getLeft(), ContextUtils.getChildReadContext(params.getRight()))
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> insertSchemaWithDb(
            TLDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertSchema(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private static DnpException toDnpException(Throwable th) {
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
        return dnpException;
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
        Single<Try<V>> accept(T subject, U params);
    }

    private <T, V, U> Single<Try<V>> chainAsync(Try<T> tryObj, U params, CheckedAsyncFunction<T, U, V> fx) {
        return tryObj
                .map(obj -> fx.accept(obj, params))
                .getOrElseGet(e -> Single.just(Try.failure(e)));
    }

    @Override
    public Single<Try<WriteResult>> insertOne(String json, WriteContext context) {
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json,
                new com.tracelink.wv.common.model.context.WriteContext());
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::insertOneWithDb));
    }

    @Override
    public Single<Try<ReadResult>> getOne(String key, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext();
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<String, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(key, readContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getOneWithDb));
    }

    @Override
    public Single<Try<WriteResult>> saveOne(String json, WriteContext context) {
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json,
                new com.tracelink.wv.common.model.context.WriteContext());
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::saveOneWithDb));
    }

    @Override
    public Single<Try<DeleteResult>> deleteOne(String key, WriteContext context) {
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(key,
                new com.tracelink.wv.common.model.context.WriteContext());
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::deleteOneWithDb));
    }

    @Override
    public Single<Try<WriteResult>> insertMany(List<String> jsons, WriteContext context) {
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons,
                new com.tracelink.wv.common.model.context.WriteContext());
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::insertManyWithDb));
    }

    private Single<Try<WriteResult>> insertSchema(TLDatabase db, List<String> schemas) {
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(schemas,
                new com.tracelink.wv.common.model.context.WriteContext());
        return insertSchemaWithDb(db, params);
    }

    /**
     * Insert Schemas with worldview api.
     *
     * @param schemas to be inserted
     * @return WriteResult from insertSchema
     */
    public Single<Try<WriteResult>> insertSchema(List<String> schemas) {
        return insertSchema(internalDatabase, schemas);
    }

    @Override
    public Single<Try<WriteResult>> saveMany(List<String> jsons, WriteContext context) {
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons,
                new com.tracelink.wv.common.model.context.WriteContext());
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::saveManyWithDb));
    }

    @Override
    public Single<Try<DeleteResult>> deleteMany(List<String> keys, WriteContext context) {
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(keys,
                new com.tracelink.wv.common.model.context.WriteContext());
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::deleteManyWithDb));
    }

    @Override
    public Single<Try<BatchWriteResult>> batchWrite(WriteBatch batch, WriteContext context) {
        Pair<WriteBatch, com.tracelink.wv.common.model.context.WriteContext> params =
                Pair.of(batch, new com.tracelink.wv.common.model.context.WriteContext());
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::batchWriteWithDb));
    }

    @Override
    public Single<Try<ReadResult>> getMany(List<String> keys, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext();
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(keys, readContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getManyWithDb));
    }

    @Override
    public Single<Try<ReadResult>> scan(String lastScanKey, int pageSize, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext();
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<Pair<String, Integer>, com.tracelink.wv.common.model.context.ReadContext> params =
                Pair.of(Pair.of(lastScanKey, pageSize), readContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::scanWithDb));
    }

    @Override
    public Single<Try<ReadResult>> query(Query query, ReadContext context) {
        // TODO: use thread pool
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext();
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        return getDbInstance()
                .flatMap(
                        databases -> databases.flatMap(db -> WorldviewQueryConverter.toWorldviewQueryWithScope(query))
                                .map(qws -> Pair.of(qws, readContext))
                                .mapException(e -> new ValidationException("Bad query content.", e))
                                .map(params -> chainAsync(databases, params, this::queryWithDb))
                                .getOrElseGet(e -> Single.just(Try.failure(e)))
                );
    }

    @Override
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl();
    }
}
