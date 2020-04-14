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
import com.tracelink.dnp.sdk.database.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewBatchWriteResultImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewWriteResultImpl;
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
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKeys;

public class WorldviewDatabaseImpl implements Database {

    private WorldviewDatabase internalDatabase;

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

    private Single<Try<WorldviewDatabase>> createInternalDb() {
        return Single.just(Try.ofNullable(internalDatabase))
                .map(ob -> {
                    if (internalDatabase == null) {
                        WorldviewClientRx worldviewClientRx =
                                new WorldviewClientLogicalRxImpl(new CommunicationChannelFactory(vertx), contextLogger);
                        DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                                .setDbName(dbName)
                                .setDataspace(dataspace)
                                .build();
                        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext tldbContext =
                                new com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext();
                        com.tracelink.wv.common.model.context.WriteContext writeContext =
                                new com.tracelink.wv.common.model.context.WriteContext(tldbContext.getContextLogger());
                        contextLogger.info("Worldview initialization. DB name is {}.", dbName);
                        // please be careful with blockingGet(), this is a special case to use it here.
                        // this may be a temporary solution to make sure only 1 thread run create db
                        // TODO find solution to replace blockingGet
                        this.internalDatabase = worldviewClientRx.createDb(dbConfig, writeContext).blockingGet();
                        this.loadSchema();
                    }
                    return internalDatabase;
                })
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .subscribeOn(Schedulers.single());
    }

    private Single<Try<String>> deleteInternalDb() {
        contextLogger.info("Worldview initialization. DB name is {}.", dbName);
        WorldviewClientRx worldviewClientRx =
                new WorldviewClientLogicalRxImpl(new CommunicationChannelFactory(vertx), contextLogger);
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext tldbContext =
                new com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext();
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(tldbContext.getContextLogger());
        return worldviewClientRx.deleteDataspace(dataspace, writeContext)
                .doOnSuccess(dsName -> WorldviewClientsCache.getInstance().removeWvClientsWithDataspace(dataspace))
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure);
    }

    private Single<WorldviewDatabase> loadSchema() {
        if (appName != null) {
            List<String> schemas = SchemasRepo.getInstance(contextLogger)
                    .getListOfTypesAndRelationshipsSchemasForApp(appName);
            return insertSchema(schemas, new WriteContext.Builder().build())
                    .map(writeResults -> internalDatabase);
        } else {
            contextLogger.warn("appName is not assigned for {}, will ignore schema loading.", dbName);
            return Single.just(internalDatabase);
        }
    }

    private Single<Try<WorldviewDatabase>> getDbInstance() {
        return Optional.ofNullable(internalDatabase)
                .map(Try::success)
                .map(Single::just)
                .orElseGet(this::createInternalDb);
    }

    private Single<Try<WriteResult>> insertOneWithDb(
            WorldviewDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertOne(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> saveOneWithDb(
            WorldviewDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveOne(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<DeleteResult>> deleteOneWithDb(
            WorldviewDatabase db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.deleteOne(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewDeleteResultImpl::new)
                        .map(r -> (DeleteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> getOneWithDb(
            WorldviewDatabase db, Pair<String, com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.getOne(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> getManyWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.getMany(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> insertManyWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertMany(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> saveManyWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        WorldviewWriteBatch wvWriteBatch = new WorldviewWriteBatchImpl();
        Try<WorldviewWriteBatch> wvWriteBatchTry = wvWriteBatch.save(params.getLeft(), new WorldviewWriteOptions());
        if (wvWriteBatchTry.isFailure()) {
            return Single.just(Try.failure(new BadRequestException("client error.", wvWriteBatchTry.getCause())));
        } else {
            return db.saveMany(wvWriteBatchTry.get(), params.getRight())
                    .map(res -> res.map(WorldviewWriteResultImpl::new)
                            .map(r -> (WriteResult) r)
                            .mapException(WorldviewDatabaseImpl::toDnpException)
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
            return db.saveMany(wvWriteBatchTry.get(), params.getRight())
                    .map(res -> res.map(WorldviewDeleteResultImpl::new)
                            .map(r -> (DeleteResult) r)
                            .mapException(WorldviewDatabaseImpl::toDnpException)
                    );
        }
    }

    private Single<Try<BatchWriteResult>> batchWriteWithDb(WorldviewDatabase db,
                           Pair<WorldviewWriteBatch, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveMany(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewBatchWriteResultImpl::new)
                        .map(r -> (BatchWriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> scanWithDb(
            WorldviewDatabase db, Pair<Pair<String, Integer>,
            com.tracelink.wv.common.model.context.ReadContext> params) {
        Pair<String, Integer> scanInfo = params.getLeft();
        return db.scan(scanInfo.getLeft(), scanInfo.getRight(), params.getRight())
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<ReadResult>> queryWithDb(WorldviewDatabase db,
                                                Pair<com.tracelink.wv.common.model.query.QueryWithScope,
                                                        com.tracelink.wv.common.model.context.ReadContext> params) {
        return db.query(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewReadResultImpl::new)
                        .map(r -> (ReadResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
                );
    }

    private Single<Try<WriteResult>> insertSchemaWithDb(
            WorldviewDatabase db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertSchema(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewWriteResultImpl::new)
                        .map(r -> (WriteResult) r)
                        .mapException(WorldviewDatabaseImpl::toDnpException)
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
    public Single<Try<WriteResult>> insertOne(String json, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(generateRandomLicensePlate());
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, writeContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::insertOneWithDb));
    }

    @Override
    public Single<Try<ReadResult>> getOne(String key, ReadContext context) {
        key = toEffectiveKey(key);
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(generateRandomLicensePlate());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<String, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(key, readContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getOneWithDb));
    }

    @Override
    public Single<Try<WriteResult>> saveOne(String json, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(generateRandomLicensePlate());
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, writeContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::saveOneWithDb));
    }

    @Override
    public Single<Try<DeleteResult>> deleteOne(String key, WriteContext context) {
        key = toEffectiveKey(key);
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(generateRandomLicensePlate());
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(key, writeContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::deleteOneWithDb));
    }

    @Override
    public Single<Try<WriteResult>> insertMany(List<String> jsons, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(generateRandomLicensePlate());
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons, writeContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::insertManyWithDb));
    }

    /**
     * Insert Schemas with worldview api.
     *
     * @param schemas to be inserted
     * @param context to be used
     * @return WriteResult from insertSchema
     */
    public Single<Try<WriteResult>> insertSchema(List<String> schemas, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(generateRandomLicensePlate());
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(schemas, writeContext);
        // internalDatabase must be ready before this call
        return insertSchemaWithDb(internalDatabase, params);
    }

    @Override
    public Single<Try<WriteResult>> saveMany(List<String> jsons, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(generateRandomLicensePlate());
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons, writeContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::saveManyWithDb));
    }

    @Override
    public Single<Try<DeleteResult>> deleteMany(List<String> keys, WriteContext context) {
        keys = toEffectiveKeys(keys);
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(generateRandomLicensePlate());
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(keys, writeContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::deleteManyWithDb));
    }

    @Override
    public Single<Try<BatchWriteResult>> batchWrite(WriteBatch batch, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(generateRandomLicensePlate());
        WorldviewWriteBatch wvBatch = ((WriteBatchImpl) batch).toWorldviewWriteBatch();
        Pair<WorldviewWriteBatch, com.tracelink.wv.common.model.context.WriteContext> params =
                Pair.of(wvBatch, writeContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::batchWriteWithDb));
    }

    @Override
    public Single<Try<ReadResult>> getMany(List<String> keys, ReadContext context) {
        keys = toEffectiveKeys(keys);
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(generateRandomLicensePlate());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(keys, readContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getManyWithDb));
    }

    @Override
    public Single<Try<ReadResult>> scan(String lastScanKey, int pageSize, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(generateRandomLicensePlate());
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
                new com.tracelink.wv.common.model.context.ReadContext(generateRandomLicensePlate());
        readContext.setKeyOnly(context.isKeyOnly());
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        return WorldviewQueryConverter.toWorldviewQueryWithScope(query)
                .map(qws -> Pair.of(qws, readContext))
                .mapException(e -> new ValidationException("Bad query content.", e))
                .map(
                        params -> getDbInstance()
                                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::queryWithDb)))
                .getOrElseGet(e -> Single.just(Try.failure(e)));
    }

    @Override
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl();
    }

    /**
     * Generate a random LP. Used when a request is generated internally, or a request from endpoint,
     * in which cases the request itself does not contain a LP.
     *
     * This method is using same way to generate LP as lib-logging
     * If it is necessary to keep LP format same, please check lib-logging and keep up with it.
     * @return a random string as LP
     */
    public static String generateRandomLicensePlate() {
        return RandomStringUtils.randomAlphanumeric(6);
    }

}
