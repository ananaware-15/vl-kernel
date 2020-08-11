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
import com.tracelink.dnp.sdk.context.SchemaRepoObserver;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.TLDBQueryConverter;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewBatchWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ContextUtils;
import com.tracelink.dnp.utils.functional.Try;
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

public class TLDBClientRxImpl implements TLDBClientRx, SchemaRepoObserver {

    private TLDatabaseRx internalDatabase;

    private String appName;

    private String dbName;

    private String dataspace;

    private Vertx vertx;

    private Map<String, String> topicToSchemaMap = Maps.newHashMap();

    private ContextLogger defaultLogger;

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
        defaultLogger = builder.defaultLogger;
    }

    public static Builder builder() {
        return new Builder();
    }

    private Single<TLDatabaseRx> loadSchema(TLDatabaseRx db, ContextLogger logger) {
        if (appName != null) {
            logger.info("loading schemas of app {} to db {}", appName, dbName);
            var schemasList =
                    SchemasRepo.getInstance(vertx, logger)
                            .getListOfTypesAndRelationshipsSchemasForApp(appName);

            return schemasList.flatMapSingle(schemas -> {
                if (schemas == null || schemas.isEmpty()) {
                    logger.warn("schemas is not found for {}. Will skip schema loading.", appName);
                    return Single.just(db);
                } else {
                    defaultLogger.info("Schemas to insert {}", schemas.size());
                    return insertSchema(db, schemas, logger)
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
            worldviewClientRx.createDbRx(dbConfig, writeContext)
                    .subscribeOn(Schedulers.single())
                    .doOnSuccess(db -> {
                        internalDatabase = db;
                        SchemasRepo.getInstance(vertx, logger).addListener(this);
                        logger.info("Registered Listener");
                    })
                    .flatMap(db -> loadSchema(db, logger))
                    .doOnSuccess(item -> logger.info("Finished registering TLDB client"))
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
            insertSchema(internalDatabase, schemas, defaultLogger)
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
        Single<V> accept(T subject, U params);
    }

    private <T, V, U> Single<V> chainAsync(T subject, U params, CheckedAsyncFunction<T, U, V> fx) {
        return fx.accept(subject, params);
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::insertOneWithDb));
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
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(context.getContextLogger());
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::saveOneWithDb));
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
     *
     * "Admin" method, not used by users.
     *
     * @param schemas to be inserted
     * @param logger logger received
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
        private ContextLogger defaultLogger;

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

        public Builder withContextLogger(ContextLogger logger) {
            defaultLogger = logger;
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
}
