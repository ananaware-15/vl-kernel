package com.tracelink.dnp.sdk.database.worldview;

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
import com.tracelink.dnp.api.exceptions.LowerSchemaVersionException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.NotUniqueException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.sdk.context.SchemaRepoObserver;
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
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDBWriteOptions;
import com.tracelink.wv.client.api.TLDatabase;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.client.exception.WvDbException;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.client.exception.WvWriteException;
import com.tracelink.wv.common.internal.communication.CommunicationChannelFactory;
import com.tracelink.wv.common.model.misc.ConsistencyMode;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.SchemasRepo.RELATIONSHIPS_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.TYPES_KEY;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKeys;

@Deprecated
public class WorldviewDatabaseImpl implements Database, SchemaRepoObserver {

    private TLDatabase internalDatabase;

    private final String appName;

    private final String dbName;

    private final String dataspace;

    private final Vertx vertx;

    private final ContextLogger defaultLogger;

    /**
     * Constructor for WorldviewDatabaseImpl.
     * <p>
     * keep it public for testing purpose
     *
     * @param builder builder of WorldviewDatabaseImpl
     */
    public WorldviewDatabaseImpl(Builder builder) {
        appName = builder.appName;
        dbName = builder.dbName;
        dataspace = builder.dataspace;
        vertx = builder.vertx;
        defaultLogger = builder.defaultLogger;
    }

    public static Builder builder() {
        return new Builder();
    }

    private Single<TLDatabase> loadSchema(TLDatabase db, ContextLogger logger) {
        if (appName != null) {
            logger.info("loading schemas of app {} to db {}", appName, dbName);
            var schemasList =
                    SchemasRepo.getInstance(vertx, logger)
                            .getListOfTypesAndRelationshipsSchemasForApp(appName);

            return schemasList.flatMapSingle(schemas -> {
                if (schemas.isEmpty()) {
                    logger.warn("schemas is not found for {}. Will skip schema loading.", appName);
                    return Single.just(db);
                } else {
                    defaultLogger.info("Schemas to insert {}", schemas.size());
                    defaultLogger.debug("SchemaInfo: {}", schemas);
                    return insertSchema(db, schemas)
                            // propagate the exception from Try to Single
                            .map(Try::get)
                            .map(writeResults -> {
                                logger.info("Loaded {} schemas to TLDB for app {} in dataspace {}",
                                        schemas.size(), appName, dataspace);
                                return db;
                            })
                            .doOnError(e -> logger.error("error in loading schema for app {} in dataspace {}.",
                                    appName, dataspace, e));
                }
            });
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
    public Single<WorldviewDatabaseImpl> initDbInstance(ContextLogger logger) {
        if (internalDatabase == null) {
            TLDBAdminClientRx worldviewClientRx =
                    new TLDBAdminClientRxImpl(new CommunicationChannelFactory(vertx), logger);
            DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                    .setDbName(dbName)
                    .setDataspace(dataspace)
                    .build();
            logger.info("Start TLDB client initialization. DB name is {}.", dbName);
            return worldviewClientRx.createDb(dbConfig, ContextUtils.getChildWriteContext())
                    .subscribeOn(Schedulers.single())
                    .doOnSuccess(db -> {
                        internalDatabase = db;
                        SchemasRepo.getInstance(vertx, logger).addListener(this);
                        logger.info("Registered Listener");
                    })
                    .flatMap(db -> loadSchema(db, logger))
                    .doOnSuccess(item -> logger.info("Finished registering TLDB client"))
                    .map(db -> this)
                    .onErrorResumeNext(e -> handleInitDbError(e, logger));
        }
        return Single.just(this);
    }

    private Single<WorldviewDatabaseImpl> handleInitDbError(Throwable th, ContextLogger logger) {
        logger.error("Failed to initialize TLDB client.", th);
        return Single.error(toDnpException(th));
    }

    private Single<TLDatabase> getDbInstance() {
        return Try.ofNullable(internalDatabase)
                .mapException(e -> new InternalServerErrorException("Failed to initialize tldb", e))
                .toSingle();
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

    private Single<Try<BatchWriteResult>> batchWriteWithDb(
            TLDatabase db,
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
            case SCHEMA_VALIDATION_ERROR:
                dnpException = new SchemaValidationException(code.name(), ex);
                break;
            case LOWER_SCHEMA_VERSION_ERROR:
                dnpException = new LowerSchemaVersionException(code.name(), ex);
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

    @Override
    public void update(SchemasRepo repo, String appName, Map<String, String> newItems) {
        // Only update if load is for current app
        if (appName.equalsIgnoreCase(this.appName)) {
            defaultLogger.info("Updating TLDB schema repo {}", newItems.size());
            var schemas = newItems.entrySet().stream()
                    .filter(entry -> entry.getKey().startsWith(TYPES_KEY)
                            || entry.getKey().startsWith(RELATIONSHIPS_KEY))
                    .map(Map.Entry::getValue)
                    .collect(Collectors.toList());

            defaultLogger.info("Schemas to insert {}", schemas.size());
            defaultLogger.debug("SchemaInfo: {}", schemas);
            insertSchema(internalDatabase, schemas)
                    .subscribe(x -> defaultLogger.info("Loaded {} schemas to TLDB for app {} in dataspace {}",
                            schemas.size(), appName, dataspace),
                            e -> defaultLogger.error("error in loading schema for app {} in dataspace {}.",
                                    appName, dataspace, e));
        }
    }

    @Override
    public void remove(SchemasRepo repo, String appName) {
        // TODO implement schema clean up sometime, currently no fuction on client
    }

    @FunctionalInterface
    public interface CheckedAsyncFunction<T, U, V> {
        Single<Try<V>> accept(T subject, U params);
    }

    private <T, V, U> Single<Try<V>> chainAsync(T tryObj, U params, CheckedAsyncFunction<T, U, V> fx) {
        return Try.ofNullable(tryObj)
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
        return getDbInstance().flatMap(db -> insertSchema(db, schemas));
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
                        databases -> Try.ofNullable(databases)
                                .flatMap(db -> WorldviewQueryConverter.toWorldviewQueryWithScope(query))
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

    public static class Builder {
        private String appName;
        private String dbName;
        private String dataspace;
        private Vertx vertx;
        private ContextLogger defaultLogger;

        public Builder() {
        }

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

        public Builder withLogger(ContextLogger logger) {
            defaultLogger = logger;
            return this;
        }

        /**
         * Build the tldb client
         *
         * @return tldb client
         */
        public WorldviewDatabaseImpl build() {
            return new WorldviewDatabaseImpl(this);
        }
    }
}
