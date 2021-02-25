package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.base.Strings;
import com.tracelink.dnp.api.context.logging.ContextLogger;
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
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.LowerSchemaVersionException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.NotUniqueException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemaRepoObserver;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewBatchWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.NoOpRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBDataLoader;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader;
import com.tracelink.dnp.sdk.context.worldview.utils.ContextUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import io.reactivex.schedulers.Schedulers;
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
import com.tracelink.wv.common.internal.communication.DataWrapper;
import com.tracelink.wv.common.model.misc.ConsistencyMode;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wv.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.common.util.schema.SchemaUtils;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryCacheResult;
import com.tracelink.wvcache.rx.querycache.QueryScopeField;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import javax.persistence.PersistenceException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.SchemasRepo.RELATIONSHIPS_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.TYPES_KEY;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.WriteDataWrapper.Type.BATCH;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.WriteDataWrapper.Type.DELETE;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.WriteDataWrapper.Type.INSERT;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.WriteDataWrapper.Type.SAVE;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKeys;

public class TLDBDelegator implements SchemaRepoObserver {

    private final String appName;
    private final String dbName;
    private final String dataspace;
    private final ModuleContext moduleContext;
    private final Vertx vertx;
    private final ContextLogger defaultLogger;
    private TLDatabaseRx internalDatabase;
    private TLDBClientRxCacheAdapter cacheAdapter;
    private static final TLDBClientRxCacheAdapter DEFAULT_CACHE_ADAPTER = new NoOpRxCacheAdapter();
    
    /**
     * Constructor for TLDBDelegator.
     *
     * keep it public for testing purpose
     *
     * @param builder builder of TLDBDelegator
     */
    public TLDBDelegator(Builder builder) {
        appName = builder.appName;
        dbName = builder.dbName;
        dataspace = builder.dataspace;
        moduleContext = builder.moduleContext;
        vertx = builder.vertx;
        defaultLogger = builder.defaultLogger;
        cacheAdapter = builder.cacheAdapter == null ? DEFAULT_CACHE_ADAPTER : builder.cacheAdapter;
    }

    public static Builder builder() {
        return new Builder();
    }

    public TLDBDelegator setCacheAdapter(TLDBClientRxCacheAdapter val) {
        this.cacheAdapter = val;
        return this;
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
    public Single<TLDBDelegator> initDbInstance(ContextLogger logger) {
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
            return worldviewClientRx.createDbRx(dbConfig, writeContext)
                    .doOnSuccess(db -> {
                        internalDatabase = db;
                        SchemasRepo.getInstance(vertx, logger).addListener(this);
                        logger.info("Registered Listener for DB {}", dbName);
                    })
                    .flatMap(db -> loadSchema(db, logger))
                    .doOnSuccess(item -> logger.info("Finished registering TLDB client for DB {}", dbName))
                    .map(db -> this)
                    .onErrorResumeNext(e -> handleInitDbError(e, logger));
        }
        return Single.just(this);
    }

    private Single<TLDBDelegator> handleInitDbError(Throwable th, ContextLogger logger) {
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
        WriteDataWrapper dataWrapper = WriteDataWrapper.createForObjectList(INSERT,
                                                                            List.of(params.getLeft()),
                                                                            defaultLogger);

        return Single.just(dataWrapper)
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> insertOneWithDbOnly(db,params)
                                     .flatMap(wr -> Single.just(dw.setWriteResult(wr))))
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> Single.just(dw.getWriteResult())
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException));
    }

    private Single<WriteResult> insertOneWithDbOnly(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertOne(params.getLeft(),ContextUtils.getChildWriteContext(params.getRight()))
          .map(WorldviewWriteResultImpl::new)
          .map(res -> (WriteResult) res)
          .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    Single<List<String>> getDocumentsAsStrings(TLDatabaseRx db,
                                                       List<String> pks,
                                                       ContextLogger logger) {
        if (pks.isEmpty()) {
            return Single.just(List.of());
        }
        com.tracelink.wv.common.model.context.ReadContext rc = new com.tracelink.wv.common.model.context.ReadContext();
        return getManyWithDbOnly(db, toEffectiveKeys(pks), rc)
                .flatMap(rr -> {
                    return Single.just(rr.documents().stream()
                                         .map(rre -> rre.payload().get()).collect(Collectors.toList()));
                });
    }

    /*
     * Otherwise, returns a WriteBatch that pulls the scope keys from the supplied
     * payloads and updates them in the db.
     * The update does not change the records except for incrementing the txSeq in the metadata.
     */
    Single<WriteBatch> getBatchUpdateForQueryScopes(TLDatabaseRx db, List<String> payloads, ContextLogger logger) {
        WriteOptions writeOptions = new WriteOptions();
        writeOptions.setSkipVerChk(true);
        writeOptions.setCreateIfNotExist(true);

        return Observable.fromIterable(payloads)
                .flatMapSingle(payload -> db.getScopeIndexesFromPayload(payload, "qc-scope"))
                .flatMapIterable(s -> s)
                .flatMap(s -> {
                    String pk = s.replaceAll(":v[0-9]+.json:",":");
                    String qcso = SchemaUtils.getNewQueryCacheScopeObject("qc-scope", pk);
                    return Observable.just(qcso);
                }).distinct()
                  .toList()
                  .flatMap(qcsos -> createWriteBatch().update(qcsos, writeOptions)
                                                      .toSingle())
                  .doOnError(e -> logger.error("updateQueryScopeKeys: err", e));
    }

    /*
     * Returns a Single that when subscribed to, will attempt to invalidate the cached
     * data associated with the objects in the supplied WriteDataWrapper.
     */
    private Single<WriteDataWrapper> invalidate(TLDatabaseRx db,
                                                WriteDataWrapper dataWrap,
                                                com.tracelink.wv.common.model.context.WriteContext writeContext,
                                                ContextLogger logger) {
        return Single.just(dataWrap)
              .flatMap(dw -> {
                  if (!cacheAdapter.isDataCacheEnabled()) {
                      return Single.just(dw);
                  }
                  return cacheAdapter.invalidateByKeys(List.copyOf(dw.getKeysForUpdate()))
                              .toList()
                              .flatMap(l -> Single.just(dw));
              })
              .flatMap(dw -> {
                  if (!cacheAdapter.isQueryCacheEnabled()) {
                      return Single.just(dw);
                  }
                  return getBatchUpdateForQueryScopes(db, dw.objectsForUpdateAsJson, defaultLogger)
                          .doOnError(t -> logger.error("invalidate: updateQueryScopeKeys: err", t))
                          .flatMap(batch -> batchWriteWithDbOnly(db, Pair.of(batch, writeContext)))
                          .flatMap(bwr -> Single.just(dw));
              });
    }


    private Single<WriteResult> saveOneWithDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        WriteDataWrapper dataWrapper = WriteDataWrapper.createForObjectList(SAVE,
                                                                            List.of(params.getLeft()),
                                                                            defaultLogger);

        return Single.just(dataWrapper)
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> saveOneWithDbOnly(db,params)
                                          .flatMap(wr -> Single.just(dw.setWriteResult(wr))))
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> Single.just(dw.getWriteResult())
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException));
    }

    private Single<WriteResult> saveOneWithDbOnly(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveOne(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<DeleteResult> deleteOneWithDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        WriteDataWrapper dataWrapper = WriteDataWrapper.createForKeyList(WriteDataWrapper.Type.DELETE,
                                                                         List.of(params.getLeft()),
                                                                         defaultLogger);

        return  Single.just(dataWrapper)
                     .flatMap(dw -> {
                         if (cacheAdapter.isQueryCacheEnabled()) {
                             return getDocumentsAsStrings(db,
                                                          List.copyOf(dw.getKeysForUpdate()),
                                                          defaultLogger)
                                     .flatMap(ls -> Single.just(dw.setObjectsForUpdate(ls)));
                         }
                         return Single.just(dw);
                     })
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> deleteOneWithDbOnly(db, params)
                                            .flatMap(dr -> Single.just(dw.setDeleteResult(dr))))
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> Single.just(dw.getDeleteResult()))
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<DeleteResult> deleteOneWithDbOnly(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.deleteOne(toEffectiveKey(params.getLeft()), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewDeleteResultImpl::new)
                .map(res -> (DeleteResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }


    private Single<ReadResult> getOneWithDbOnly(
            TLDatabaseRx db, String key, com.tracelink.wv.common.model.context.ReadContext readContext) {
        return db.getOne(toEffectiveKey(key), ContextUtils.getChildReadContext(readContext))
                 .map(WorldviewReadResultImpl::new)
                 .map(res -> (ReadResult) res)
                 .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Map<String,String> toDocumentsAsJson(List<ReadResultEntry> docs) {
        return docs.stream().collect(Collectors.toMap(d -> d.primaryKey().get(),
                                                      Json::encode));
    }

    /*
     * Creates a data-loader for use with the memcache getWithLoad.
     */
    private TLDBDataLoader createDataLoader(TLDatabaseRx db,
                                            com.tracelink.wv.common.model.context.ReadContext readContext) {
        return new TLDBDataLoader(cacheAdapter.getWvCacheConfig()) {

            ReadResult readResult;
            @Override
            public Single<Map<String, String>> load(Set<String> keys) {
                defaultLogger.debug("DataLoader: getting {} records from db", keys.size());
                return db.getMany(toEffectiveKeys(List.copyOf(keys)),
                                  ContextUtils.getChildReadContext(readContext))
                         .map(WorldviewReadResultImpl::new)
                         .map(rr -> readResult = rr)
                         .map(rr -> {
                             defaultLogger.debug("DataLoader fetched {} from db", rr.documents().size());
                             return rr;
                         })
                         .flatMap(rr -> Single.just(toDocumentsAsJson(rr.documents())))
                         .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
            }
        };
    }

    /*
     * Creates a QueryLoader instance for use with the wvcache-client getQueryWithLoad method
     */
    private TLDBQueryLoader createQueryLoader(TLDatabaseRx db,
                                              com.tracelink.wv.common.model.context.ReadContext readContext,
                                              List<String> queryScopeStrings) {
        return new TLDBQueryLoader(cacheAdapter.getWvCacheConfig()) {
            ReadResult readResult;

            @Override
            public Single<QueryCacheResult> load(QueryCacheRequest queryRequest) {
                defaultLogger.debug("QueryLoader: querying db");
                return  db.query(com.tracelink.wv.common.model.query.Query.fromJson(queryRequest.getQuery()),
                                 readContext)
                          .map(WorldviewReadResultImpl::new)
                          .map(rr -> readResult = rr)
                          .map(rr -> {
                              defaultLogger.debug("QueryLoader fetched {} from db", rr.documents().size());
                              return rr;
                          })
                          //include the txId and queryScopeStrings in the QueryCacheResult
                          //so they get saved to the cache too
                          .map(rr -> {
                              List<QueryScopeField> scopeFields =
                                      queryScopeStrings.stream()
                                                       .map(s -> new QueryScopeField(s, rr.getDbTxId()))
                                                       .collect(Collectors.toList());
                              return new QueryCacheResult(Json.encode(rr),null, scopeFields);
                          });
            }

            @Override
            public Single<List<QueryScopeField>> load() {
                return Single.just(queryScopeStrings.stream()
                                                    .map(s -> new QueryScopeField(s,0))
                                                    .collect(Collectors.toList()))
                             .flatMap(qsfs -> {
                                 defaultLogger.debug("getMany: reading scope keys: begin");
                                 return db.getMany(queryScopeStrings, readContext)
                                   .map(WorldviewReadResultImpl::new)
                                   .flatMap(wri -> Single.just(Pair.of(qsfs, wri)));
                             })
                             .flatMap(pr -> Single.fromCallable(() -> {
                                 List<QueryScopeField> scopes = pr.getLeft();
                                 Map<String, Long> scopeValues = SchemaUtils.getTransactionId(pr.getRight());
                                 scopes.forEach(qsf -> qsf.setTxSeq(scopeValues.getOrDefault(qsf.getScopeIdentifier(),
                                                                                             0L)));
                                 defaultLogger.debug("getMany: {} scope keys w/ {} persisted txSeq vals found: end",
                                                     scopes.size(), scopeValues.entrySet().size());
                                 return scopes;
                             }));
            }

            @Override
            public Single<Boolean> isFresh(List<QueryScopeField> cachedQueryScopes,
                                           List<QueryScopeField> latestQueryScopes) {
                if (defaultLogger.isDebugEnabled()) {
                    for (QueryScopeField qs : cachedQueryScopes) {
                        defaultLogger.debug("cached scope: {} = {}", qs.getScopeIdentifier(), qs.getTxSeq());
                    }
                    for (QueryScopeField qs : latestQueryScopes) {
                        defaultLogger.debug("latest scope: {} = {}", qs.getScopeIdentifier(), qs.getTxSeq());
                    }
                }
                Map<String, Long> cachedScopeValues =
                        cachedQueryScopes.stream().collect(Collectors.toMap(QueryScopeField::getScopeIdentifier,
                                                                            QueryScopeField::getTxSeq));
                Map<String, Long> dbScopeValues =
                        latestQueryScopes.stream().collect(Collectors.toMap(QueryScopeField::getScopeIdentifier,
                                                                            QueryScopeField::getTxSeq));
                for (Map.Entry<String, Long> entry: cachedScopeValues.entrySet()) {
                    defaultLogger.debug("cached scope: {}:{} vs db scope {}:{}", entry.getKey(), entry.getValue(),
                                        entry.getKey(), dbScopeValues.getOrDefault(entry.getKey(),0L));
                    Long dbScopeTxSeq = dbScopeValues.getOrDefault(entry.getKey(),0L);
                    Long caScopeTxSeq = entry.getValue();
                    if (dbScopeTxSeq > caScopeTxSeq) {
                        return Single.just(false);
                    }
                }
                return Single.just(true);
            }
        };
    }

    private Single<ReadResult> getOneWithCacheAndDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.ReadContext> params) {
        TLDBDataLoader loader = createDataLoader(db,params.getRight());

        return cacheAdapter.getWithLoader(toEffectiveKey(params.getLeft()),
                                          loader,
                                          defaultLogger)
                           .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    /*
     * Returns one ReadResult or an error.
     *
     * If the request is a "keyOnly" request OR the data cache is NOT enabled, the requested record is read from the
     * underlying DB and returned to the caller in a ReadResult.
     *
     * If the request is NOT keyOnly AND the data cache IS enabled, an attempt to get the record from the
     * cache is made. If found, it is returned wrapped in a fabricated ReadResult. If not found in the cache,
     * the record is read from the underlying DB and returned to the caller in a ReadResult.
     *
     */
    private Single<ReadResult> getOneWithDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.common.model.context.ReadContext> params) {
        if (params.getRight().isKeyOnly() || ! cacheAdapter.isDataCacheEnabled()
                || params.getRight().getConsistencyMode().equals(ConsistencyMode.LATEST)) {
            return getOneWithDbOnly(db, params.getLeft(), params.getRight());
        }
        return getOneWithCacheAndDb(db, params);
    }

    private Single<ReadResult> getByIdWithDb(
            TLDatabaseRx db,
            Triple<String, Set<String>, com.tracelink.wv.common.model.context.ReadContext> params) {
        String id = params.getLeft();
        Set<String> effectiveSchemaIds = params.getMiddle().stream()
                                               .map(WorldviewDatabaseUtils::toEffectiveSchemaId)
                                               .collect(Collectors.toSet());
        return db.getById(id, effectiveSchemaIds, ContextUtils.getChildReadContext(params.getRight()))
                 .map(WorldviewReadResultImpl::new)
                 .map(res -> (ReadResult) res)
                 .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }


    /*
     * Attempts to read a list of pks from the db and returns the results as a Maybe.
     */
    private Single<ReadResult> getManyWithDbOnly(
            TLDatabaseRx db, List<String> pkList, com.tracelink.wv.common.model.context.ReadContext readContext) {
        return db.getMany(toEffectiveKeys(pkList), ContextUtils.getChildReadContext(readContext))
                .map(WorldviewReadResultImpl::new)
                .map(res -> (ReadResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<ReadResult> getManyWithCacheAndDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params) {
        Try validation = Try.of(
                () -> {
                    validate(CollectionUtils.isNotEmpty(params.getLeft()), "keys cannot be empty");
                    return true;
                }
        );
        if (validation.isFailure()) {
            defaultLogger.error("invalid getMany request.", validation.getCause());
            return toSingleDnpException(new WvReadException(WvReadException.Code.VALIDATION_ERROR, "invalid getMany request", validation.getCause()));
        }

        TLDBDataLoader loader = createDataLoader(db,params.getRight());

        return cacheAdapter.getWithLoader(Set.copyOf(toEffectiveKeys(params.getLeft())),
                                          loader,
                                          defaultLogger)
                           .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }
    private static void validate(boolean isSatisfied, String errMsg) {
        if (!isSatisfied) {
            throw new PersistenceException(errMsg);
        }
    }

    /*
     * Attempts to read a list of pks from both the cache (if enabled) and the db, returns the results as a Single.
     * If this is a keysOnly query or consistencyMode==LATEST as indicated in the ReadContext, or the dataCache
     * is not enabled, then the cache is bypassed and results will come from db only.
     */
    private Single<ReadResult> getManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params) {
        if (! cacheAdapter.isDataCacheEnabled() || params.getRight().isKeyOnly()
                || params.getRight().getConsistencyMode().equals(ConsistencyMode.LATEST)) {
            return this.getManyWithDbOnly(db, params.getLeft(), params.getRight());
        }
        return this.getManyWithCacheAndDb(db, params);
    }

    private Single<WriteResult> insertManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        WriteDataWrapper dataWrapper = WriteDataWrapper.createForObjectList(INSERT, params.getLeft(), defaultLogger);

        return Single.just(dataWrapper)
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> insertManyWithDbOnly(db, params)
                             .flatMap(wr -> Single.just(dw.setWriteResult(wr))))
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> Single.just(dw.getWriteResult()))
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<WriteResult> insertManyWithDbOnly(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertMany(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<WriteResult> saveManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        WriteDataWrapper dataWrapper = WriteDataWrapper.createForObjectList(SAVE, params.getLeft(), defaultLogger);

        return Single.just(dataWrapper)
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> saveManyWithDbOnly(db, params)
                                     .flatMap(wr -> Single.just(dw.setWriteResult(wr))))
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> Single.just(dw.getWriteResult()))
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<WriteResult> saveManyWithDbOnly(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        TLDBWriteBatch wvWriteBatch = new TLDBWriteBatchImpl();
        return wvWriteBatch.save(params.getLeft(), new TLDBWriteOptions())
                .toSingle()
                .onErrorResumeNext(e -> Single.error(new BadRequestException("client error.", e)))
                .flatMap(batch -> db.saveMany(batch, ContextUtils.getChildWriteContext(params.getRight())))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<DeleteResult> deleteManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        WriteDataWrapper dataWrapper = WriteDataWrapper.createForKeyList(DELETE, params.getLeft(), defaultLogger);

        return Single.just(dataWrapper)
                     .flatMap(dw -> {
                         if (cacheAdapter.isQueryCacheEnabled()) {
                             return getDocumentsAsStrings(db,
                                                          List.copyOf(dw.getKeysForUpdate()),
                                                          defaultLogger)
                                     .flatMap(ls -> Single.just(dw.setObjectsForUpdate(ls)));
                         }
                         return Single.just(dw);
                     })
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> deleteManyWithDbOnly(db, params)
                                        .flatMap(r -> Single.just(dw.setDeleteResult(r)))
                     )
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> Single.just(dw.getDeleteResult()))
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<DeleteResult> deleteManyWithDbOnly(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        TLDBWriteBatch wvWriteBatch = new TLDBWriteBatchImpl();
        return wvWriteBatch.delete(toEffectiveKeys(params.getLeft()), new TLDBWriteOptions())
                .toSingle()
                .onErrorResumeNext(e -> Single.error(new BadRequestException("client error.", e)))
                .flatMap(batch -> db.saveMany(batch, ContextUtils.getChildWriteContext(params.getRight())))
                .map(WorldviewDeleteResultImpl::new)
                .map(res -> (DeleteResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<BatchWriteResult> batchWriteWithDb(
            TLDatabaseRx db, Pair<WriteBatch, com.tracelink.wv.common.model.context.WriteContext> params) {
        WriteDataWrapper dataWrapper = WriteDataWrapper.createForWriteBatch(BATCH, params.getLeft(), defaultLogger);

        return Single.just(dataWrapper)
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> batchWriteWithDbOnly(db, params)
                                  .flatMap(r -> Single.just(dw.setBatchWriteResult(r))))
                     .flatMap(dw -> invalidate(db, dw, params.getRight(), defaultLogger))
                     .flatMap(dw -> Single.just(dw.getBatchWriteResult()))
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }


    private Single<BatchWriteResult> batchWriteWithDbOnly(
            TLDatabaseRx db, Pair<WriteBatch, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.saveMany(((WriteBatchImpl) params.getLeft()).toTLDBWriteBatch(),
                            ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewBatchWriteResultImpl::new)
                .map(res -> (BatchWriteResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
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
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    /*
     * for query cache to be enabled, must be configured in cacheAdapter, and incoming query
     * must have at least 1 queryScope defined.
     */
    private boolean isTrueQueryCacheEnabled(com.tracelink.wv.common.model.query.QueryWithScope query,
                                            List<String> queryScopes) {
        return cacheAdapter.isQueryCacheEnabled()
                && CollectionUtils.isNotEmpty(queryScopes);
    }

    private boolean isDataCacheEnabled() {
        return cacheAdapter.isDataCacheEnabled();
    }

    private Single<ReadResult> queryWithDb(TLDatabaseRx db,
                                           Triple<com.tracelink.wv.common.model.query.QueryWithScope,
                                                   com.tracelink.wv.common.model.context.ReadContext,
                                                   List<String>> params) {
        if (params.getMiddle().isKeyOnly()) {
            return queryWithDbOnly(db, params.getLeft(), params.getMiddle());
        }

        if (isTrueQueryCacheEnabled(params.getLeft(), params.getRight())) {
            return queryWithTrueQueryCache(db, params.getLeft(), params.getMiddle(), params.getRight());
        } else if (isDataCacheEnabled()) {
            return queryWithCacheAndDb(db, params.getLeft(), params.getMiddle());
        } else {
            return queryWithDbOnly(db, params.getLeft(), params.getMiddle());
        }

    }

    private Single<ReadResult> queryWithDbOnly(TLDatabaseRx db,
                                           com.tracelink.wv.common.model.query.QueryWithScope queryWithScope,
                                               com.tracelink.wv.common.model.context.ReadContext readContext) {
        return db.query(queryWithScope, ContextUtils.getChildReadContext(readContext))
                 .map(WorldviewReadResultImpl::new)
                 .map(res -> (ReadResult) res)
                 .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    /*
     * get list of keys from a ReadResult
     */
    private List<String> getPksFrom(WorldviewReadResultImpl readResult) {
        return readResult.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
    }

    private Single<ReadResult> queryWithTrueQueryCache(TLDatabaseRx db,
                                                   com.tracelink.wv.common.model.query.QueryWithScope queryWithScope,
                                                   com.tracelink.wv.common.model.context.ReadContext readContext,
                                                   List<String> queryScopeStrings) {
        QueryCacheRequest queryCacheRequest = new QueryCacheRequest();
        queryCacheRequest.setQuery(queryWithScope.toJson());
        queryCacheRequest.setAttrib(null);

        TLDBQueryLoader loader = createQueryLoader(db, readContext, queryScopeStrings);

        return cacheAdapter.getQueryWithLoader(queryCacheRequest, loader, defaultLogger);
    }

    private Single<ReadResult> queryWithCacheAndDb(TLDatabaseRx db,
                                                   com.tracelink.wv.common.model.query.QueryWithScope queryWithScope,
                                                   com.tracelink.wv.common.model.context.ReadContext readContext) {
        TLDBDataLoader loader = this.createDataLoader(db, readContext);
        
        return Single.just(new ReadResultBlender(readContext, queryWithScope))
                     .map(blender -> {
                         blender.getReadContext().setKeyOnly(true); //want keys satisfying the query
                         //need full primary keys not just OBJECT_ID
                         blender.queryWithScope.setKeyFormat(com.tracelink.wv.common.model.query.Query
                                                                     .KeyFormat.PRIMARY_KEY);
                         return blender;
                     })
                     //get the pks that satisfy the query
                     .flatMap(blender -> queryWithDbOnly(db, blender.queryWithScope, blender.readContext)
                             .doOnError(t -> defaultLogger.error("queryWithDbOnly err", t))
                             .map(readResult -> {
                                 blender.setRequestedPks(getPksFrom((WorldviewReadResultImpl) readResult));
                                 blender.setDbReadResult((WorldviewReadResultImpl)readResult);
                                 return blender;
                             }))
                     //now we have keys, pagingInfo, and facets - get docs from cache (or use loader to get from db)
                     .flatMap(blender -> cacheAdapter.getWithLoader(Set.copyOf(blender.getRequestedPks()),
                                                                    loader,
                                                                    defaultLogger)
                             .doOnError(t -> defaultLogger.error("getWithLoader err", t))
                             .flatMap(rr -> {
                                 // to ensure we retain the pagingInfo and facets, inject the documents found
                                 // in the cache into the "keyOnly" readResult
                                 return Single.<ReadResult>just(blender.dbReadResult.setDocuments(rr.documents()));
                             }))
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<WriteResult> insertSchemaWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params) {
        return db.insertSchema(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private static Maybe toMaybeDnpException(Throwable th) {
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
        return Maybe.error(dnpException);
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
            case FORBIDDEN:
                dnpException = new ForbiddenException(code.name(), ex);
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
            case FORBIDDEN:
                dnpException = new ForbiddenException(code.name(), ex);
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
            case FORBIDDEN:
                dnpException = new ForbiddenException(code.name(), ex);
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
        return fx.accept(subject, params).observeOn(Schedulers.io());
    }

    /**
     * Insert one record into LogicalDB.
     * If the record is already in the DB, an exception will be thrown.
     *
     * @param json a json represents data to be inserted
     * @param contextPack write request context pack
     * @return An observable that displays result of insertion.
     */
    public Single<WriteResult> insertOne(String json, WriteContextPack contextPack) {
        com.tracelink.wv.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::insertOneWithDb));
    }

    /**
     * Get one record from LogicalDB.
     * The records may or may not be in DB.
     * If it does not exist, a null record will be returned.
     *
     * @param key primary key of the record that will be got.
     * @param contextPack read request context pack
     * @return An observable that displays result of getting one record.
     */
    public Single<ReadResult> getOne(String key, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<String, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(key, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getOneWithDb));
    }

    /**
     * Get one record after the provided database transaction id from LogicalDB.
     * The records may or may not be in DB.
     * If it does not exist, a null record will be returned.
     *
     * @param key primary key of the record that will be got.
     * @param dbTxId database transaction id
     * @param contextPack read request context pack
     * @return An observable that displays result of getting one record.
     */
    public Single<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContextPack contextPack) {
        return Single.error(new BadRequestException("getOneAfterTransaction is unsupported."));
    }

    /**
     * Get the record from the latest LogicalDB view; the view is created since the time this request is issued.
     * The records may or may not be in DB.
     * If it does not exist, a null record will be returned.
     *
     * @param key primary key of the record that will be got.
     * @param contextPack read request context pack
     * @return An observable that displays result of getting one record.
     */
    public Single<ReadResult> getOneLatest(String key, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<String, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(key, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getOneWithDb));
    }

    /**
     * Get records with the id and schema ids from LogicalDB.
     * The records may or may not be in DB.
     * If it does not exist, a null record will be returned.
     *
     * @param id id of the records that will be got.
     * @param schemaIds schema ids of the documents.
     * @param contextPack read request context
     * @return An observable that displays result of getting records.
     */
    public Single<ReadResult> getById(String id, Set<String> schemaIds, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Triple<String, Set<String>, com.tracelink.wv.common.model.context.ReadContext> params
                = Triple.of(id, schemaIds, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getByIdWithDb));
    }

    /**
     * Get records with id and schema ids after the provided database transaction id from LogicalDB.
     * The records may or may not be in DB.
     * If it does not exist, a null record will be returned.
     *
     * @param id id of the records that will be got.
     * @param schemaIds schema ids of the documents.
     * @param dbTxId database transaction id
     * @param contextPack read request context
     * @return An observable that displays result of getting records.
     */
    public Single<ReadResult> getByIdAfterTransaction(String id,
                                                      Set<String> schemaIds,
                                                      long dbTxId,
                                                      ReadContextPack contextPack) {
        return Single.error(new BadRequestException("getByIdAfterTransaction is unsupported."));
    }

    /**
     * Get the records with id and schema ids from the latest LogicalDB view; the view is created since the time
     * this request is issued.
     * The records may or may not be in DB.
     * If it does not exist, a null record will be returned.
     *
     * @param id id of the records that will be got.
     * @param schemaIds schema ids of the documents.
     * @param contextPack read request context
     * @return An observable that displays result of getting records.
     */
    public Single<ReadResult> getByIdLatest(String id, Set<String> schemaIds, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Triple<String, Set<String>, com.tracelink.wv.common.model.context.ReadContext> params
                = Triple.of(id, schemaIds, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getByIdWithDb));
    }

    /**
     * Save one record into LogicalDB.
     * The record may or may not be in the DB.
     * If it already exists, the record will be updated.
     * If it does not exist, the record will be created.
     *
     * @param json the record to be saved
     * @param contextPack write request context pack
     * @return An observable that displays the result of saving one record.
     */
    public Single<WriteResult> saveOne(String json, WriteContextPack contextPack) {
        com.tracelink.wv.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(json, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::saveOneWithDb));
    }

    /**
     * Delete one record from LogicalDB.
     * The record should be in DB.
     * If it does not exist, an exception will be thrown.
     *
     * @param key primary key of the record that will be deleted.
     * @param contextPack write request context pack
     * @return An observable that displays result of deletion.
     */
    public Single<DeleteResult> deleteOne(String key, WriteContextPack contextPack) {
        com.tracelink.wv.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Pair<String, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(key, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::deleteOneWithDb));
    }

    /**
     * Insert many records into LogicalDB.
     * If some of records are already in the DB, no record will be inserted,
     * and an exception will be thrown.
     *
     * @param jsons A list of jsons, each json represents one record to insert.
     * @param contextPack write request context pack
     * @return An observable that displays result of inserting multiple records.
     */
    public Single<WriteResult> insertMany(List<String> jsons, WriteContextPack contextPack) {
        com.tracelink.wv.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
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

    /**
     * Save many records into LogicalDB. The records may or may not be in the DB.
     * If one already exists, the record will be updated.
     * If one does not exist, the record will be created.
     *
     * @param jsons A list of jsons, each json represents one record to insert.
     * @param contextPack write request context pack
     * @return An observable that displays result of saving multiple records.
     */
    public Single<WriteResult> saveMany(List<String> jsons, WriteContextPack contextPack) {
        com.tracelink.wv.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(jsons, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::saveManyWithDb));
    }

    /**
     * Delete many records from LogicalDB. The record should be in DB.
     * If one or many records do not exist, no records will be deleted,
     * and an exception will be thrown.
     *
     * @param keys A list of primary keys of which records will be deleted.
     * @param contextPack write request context pack
     * @return An observable that displays result of deleting multiple records.
     */
    public Single<DeleteResult> deleteMany(List<String> keys, WriteContextPack contextPack) {
        com.tracelink.wv.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Pair<List<String>, com.tracelink.wv.common.model.context.WriteContext> params = Pair.of(keys, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::deleteManyWithDb));
    }

    /**
     * Batch write records into LogicalDB. user can perform create/update/save/delete
     *
     * @param batch A list of jsons, each json represents one record to insert.
     * @param contextPack write request context pack
     * @return An observable that displays result of saving multiple records.
     */
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContextPack contextPack) {
        com.tracelink.wv.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Pair<WriteBatch, com.tracelink.wv.common.model.context.WriteContext> params =
                Pair.of(batch, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::batchWriteWithDb));
    }

    /**
     * Get multiple records from LogicalDB. The records may or may not be in DB.
     * If one already exists, the record will be returned.
     * If one does not exist, a null record will be returned.
     *
     * @param keys A list of primary keys of which records will be got.
     * @param contextPack read request context pack
     * @return An observable that displays result of getting multiple records.
     */
    public Single<ReadResult> getMany(List<String> keys, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(keys, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getManyWithDb));
    }

    /**
     * Get multiple records after the provided database transaction id from LogicalDB. The records may or may
     * not be in DB.
     *
     * If one already exists, the record will be returned.
     * If one does not exist, a null record will be returned.
     *
     * @param keys A list of primary keys of which records will be got.
     * @param dbTxId database transaction id
     * @param contextPack read request context pack
     * @return An observable that displays result of getting multiple records.
     */
    public Single<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContextPack contextPack) {
        return Single.error(new BadRequestException("getManyAfterTransaction is unsupported."));
    }

    /**
     * Get multiple records from the latest LogicalDB view; the view is created since the time this request is issued.
     * The records may or may not be in DB.
     * If one already exists, the record will be returned.
     * If one does not exist, a null record will be returned.
     *
     * @param keys A list of primary keys of which records will be got.
     * @param contextPack read request context pack
     * @return An observable that displays result of getting multiple records.
     */
    public Single<ReadResult> getManyLatest(List<String> keys, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<List<String>, com.tracelink.wv.common.model.context.ReadContext> params = Pair.of(keys, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getManyWithDb));
    }

    /**
     * Scan the database starts from a specified key with a given page-size.
     * If the lastScanKey is null, it starts from the first record.
     *
     * @param lastScanKey indicates the place to start scanning(not included).
     * @param pageSize number of records returned each time.
     * @param contextPack read request context pack
     * @return An observable that displays result of table scan.
     */
    public Single<ReadResult> scan(String lastScanKey, int pageSize, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<Pair<String, Integer>, com.tracelink.wv.common.model.context.ReadContext> params =
                Pair.of(Pair.of(lastScanKey, pageSize), readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::scanWithDb));
    }

    /**
     * Scan the database starts from a specified key with a given page-size.
     * If the lastScanKey is null, it starts from the first record.
     * This method will scan from the LogicalDB view after the provided database transaction id.
     *
     * @param lastScanKey indicates the place to start scanning(not included).
     * @param pageSize number of records returned each time.
     * @param dbTxId database transaction id
     * @param contextPack read request context pack
     * @return An observable that displays result of table scan after the provided dbTxId.
     */
    public Single<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize,
                                                   int dbTxId, ReadContextPack contextPack) {
        return Single.error(new BadRequestException("scanAfterTransaction is unsupported."));
    }

    /**
     * Scan the database starts from a specified key with a given page-size.
     * If the lastScanKey is null, it starts from the first record.
     * This method will scan from the latest LogicalDB view; the view is created since the time this request is issued.
     *
     * @param lastScanKey indicates the place to start scanning(not included).
     * @param pageSize number of records returned each time.
     * @param contextPack read request context pack
     * @return An observable that displays the latest result of table scan.
     */
    public Single<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<Pair<String, Integer>, com.tracelink.wv.common.model.context.ReadContext> params =
                Pair.of(Pair.of(lastScanKey, pageSize), readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::scanWithDb));
    }

    /**
     * Query to return one or multiple records from LogicalDB.
     *
     * @param query the query
     * @param contextPack read request context pack
     * @return An observable that displays result of querying one or multiple records.
     */
    public Single<ReadResult> query(Query query, ReadContextPack contextPack) {
        // TODO: use thread pool
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);
        return sendQuery(query, readContext);
    }

    /**
     * Query the records after the provided database transaction id from LogicalDB.
     *
     * @param query the query
     * @param dbTxId database transaction id
     * @param contextPack read request context pack
     * @return An observable that displays the result of querying one or multiple records after the provided dbTxId.
     */
    public Single<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContextPack contextPack) {
        return Single.error(new BadRequestException("queryAfterTransaction is unsupported."));
    }

    /**
     * Query records from the latest LogicalDB view; the view is created since the time this request is issued.
     *
     * @param query the query
     * @param contextPack read request context pack
     * @return An observable that displays the latest result of querying one or multiple records.
     */
    public Single<ReadResult> queryLatest(Query query, ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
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
                                         .flatMap(pr -> database.getScopeIndexesFromQuery(query, "qc-scope")
                                                                .flatMap(siq -> Single.just(Triple.of(pr.getLeft(),
                                                                                                      pr.getRight(),
                                                                                                      siq))))
                                         .flatMap(params -> chainAsync(database, params, this::queryWithDb))
                );
    }

    /**
     * Create a write batch.
     *
     * @return write batch instance
     */
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl();
    }

    private com.tracelink.wv.common.model.context.WriteContext genInternalWriteContext(WriteContextPack contextPack) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext(contextPack.getContextLogger());
        writeContext.setUserId(contextPack.getUserId());
        writeContext.setOwnerId(contextPack.getOwnerId());
        writeContext.setContextualOwnerId(contextPack.getContextualOwnerId());
        writeContext.setProcessNetworkId(contextPack.getProcessNetworkId());
        writeContext.setRequesterMemberships(contextPack.getRequesterMemberships());
        writeContext.setLinking(contextPack.isLinking());
        writeContext.setLinkingOff(contextPack.getLinkingOff());
        writeContext.setSkipVerChk(contextPack.getWriteContext().isSkipVerChk());
        writeContext.setSkipDerivedFieldWithRelationshipLookup(
                contextPack.getWriteContext().isSkipDerivedFieldWithRelationshipLookup());
        return writeContext;
    }

    private com.tracelink.wv.common.model.context.ReadContext genInternalReadContext(ReadContextPack contextPack) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext(contextPack.getContextLogger());
        readContext.setUserId(contextPack.getUserId());
        readContext.setOwnerId(contextPack.getOwnerId());
        readContext.setContextualOwnerId(contextPack.getContextualOwnerId());
        readContext.setProcessNetworkId(contextPack.getProcessNetworkId());
        readContext.setRequesterMemberships(contextPack.getRequesterMemberships());
        readContext.setLinking(contextPack.isLinking());
        readContext.setLinkingOff(contextPack.getLinkingOff());
        readContext.setKeyOnly(contextPack.getReadContext().isKeyOnly());
        readContext.setLuceneFieldsOnly(contextPack.getReadContext().isLuceneFieldsOnly());
        return readContext;
    }

    public static class Builder {
        private String appName;
        private String dbName;
        private String dataspace;
        private Vertx vertx;
        private TLDBClientRxCacheAdapter cacheAdapter;
        private ContextLogger defaultLogger;
        private ModuleContext moduleContext;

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

        public Builder withCacheAdapter(TLDBClientRxCacheAdapter val) {
            cacheAdapter = val;
            return this;
        }

        public Builder withModuleContext(ModuleContext val) {
            moduleContext = val;
            return this;
        }

        /**
         * Build the tldb client
         *
         * @return tldb client
         */
        public TLDBDelegator build() {
            return new TLDBDelegator(this);
        }
    }

    public static class WriteContextPack extends ContextPackBase<WriteContextPack> {

        private WriteContext writeContext;

        public WriteContext getWriteContext() {
            return writeContext;
        }

        public WriteContextPack setWriteContext(WriteContext writeContext) {
            this.writeContext = writeContext;
            return this;
        }

        @Override
        protected WriteContextPack toChild() {
            return this;
        }
    }

    public static class ReadContextPack extends ContextPackBase<ReadContextPack> {

        private ReadContext readContext;

        public ReadContext getReadContext() {
            return readContext;
        }

        public ReadContextPack setReadContext(ReadContext readContext) {
            this.readContext = readContext;
            return this;
        }

        @Override
        protected ReadContextPack toChild() {
            return this;
        }
    }

    abstract static class ContextPackBase<T> {

        protected ContextLogger contextLogger;
        protected String userId;
        protected String ownerId;
        protected String contextualOwnerId;
        protected String processNetworkId;
        protected Set<String> requesterMemberships;
        protected boolean linking;
        protected Set<String> linkingOff;

        protected abstract T toChild();

        public ContextLogger getContextLogger() {
            return contextLogger;
        }

        public T setContextLogger(ContextLogger contextLogger) {
            this.contextLogger = contextLogger;
            return toChild();
        }

        public String getUserId() {
            return userId;
        }

        public T setUserId(String userId) {
            this.userId = userId;
            return toChild();
        }

        public String getOwnerId() {
            return ownerId;
        }

        public T setOwnerId(String ownerId) {
            this.ownerId = ownerId;
            return toChild();
        }

        public String getContextualOwnerId() {
            return contextualOwnerId;
        }

        public T setContextualOwnerId(String contextualOwnerId) {
            this.contextualOwnerId = contextualOwnerId;
            return toChild();
        }

        public String getProcessNetworkId() {
            return processNetworkId;
        }

        public T setProcessNetworkId(String processNetworkId) {
            this.processNetworkId = processNetworkId;
            return toChild();
        }

        public Set<String> getRequesterMemberships() {
            return requesterMemberships;
        }

        public T setRequesterMemberships(Set<String> requesterMemberships) {
            this.requesterMemberships = requesterMemberships;
            return toChild();
        }

        public boolean isLinking() {
            return linking;
        }

        public T setLinking(boolean linking) {
            this.linking = linking;
            return toChild();
        }

        public Set<String> getLinkingOff() {
            return linkingOff;
        }

        public T setLinkingOff(Set<String> linkingOff) {
            this.linkingOff = linkingOff;
            return toChild();
        }
    }

    /**
     * Blends ReadResultEntrys that are found in the cache with ReadResultEntrys found in the TLDB to satisfy a
     * ReadRequest. Note that usage of this is now for Query use-case only.
     */
    static class ReadResultBlender {
        //the full list of requested primary keys
        List<String> requestedPks;
        //the query object, if request is a query
        com.tracelink.wv.common.model.query.QueryWithScope queryWithScope;
        //the readContext
        com.tracelink.wv.common.model.context.ReadContext readContext;
        //is original request keyOnly
        boolean isOriginalRequestKeyOnly;

        //entries that were found in the database
        List<ReadResultEntry> databaseEntries = new ArrayList<>();

        //the readResult returned from the DB, populated w/ReadResultEntry's that were not found in the cache
        WorldviewReadResultImpl dbReadResult;


        /*
         * Constructs a ReadResultBlender initialized with the ReadContext and the Query
         */
        ReadResultBlender(com.tracelink.wv.common.model.context.ReadContext readContext,
                          com.tracelink.wv.common.model.query.QueryWithScope queryWithScope) {
            this.readContext = readContext;
            this.isOriginalRequestKeyOnly = readContext.isKeyOnly();
            this.queryWithScope = queryWithScope;
        }

        /**
         * Get the list of records found in the database.
         *
         * @return returns the list of entries.
         */
        public List<ReadResultEntry> getDatabaseEntries() {
            return databaseEntries;
        }

        List<String> getRequestedPks() {
            return this.requestedPks;
        }

        void setRequestedPks(List<String> requestedPks) {
            this.requestedPks = requestedPks;
        }

        com.tracelink.wv.common.model.context.ReadContext getReadContext() {
            readContext.setKeyOnly(this.isOriginalRequestKeyOnly);
            return readContext;
        }

        /**
         * Set the ReadResult retrieved from TLDB. This is to contain the ReadResultEntrys that had to be
         * read from the DB because they were not found in the cache.
         * @param readResult the ReadResult
         * @return this ReadResultBlender instance
         */
        ReadResultBlender setDbReadResult(WorldviewReadResultImpl readResult) {
            this.dbReadResult = readResult;
            return this;
        }
    }

    /**
     * A class for carrying "write" (CUD) data through rxjava stream.
     */
    public static class WriteDataWrapper {
        enum Type { INSERT, SAVE, DELETE, BATCH; }

        //the type of write operation being performed
        private Type type;
        //the set of jsons being updated, inserted
        private List<String> objectsForUpdateAsJson = new ArrayList<>();
        //the set of keys being updated or deleted or inserted
        private Set<String> keysForUpdate = new HashSet<>();
        //the writeBatch being processed
        private WriteBatch writeBatch;
        private WriteResult writeResult;
        private DeleteResult deleteResult;
        private BatchWriteResult batchWriteResult;
        private ContextLogger logger;

        private WriteDataWrapper(Type type, ContextLogger val) {
            this.type = type;
            this.logger = val;
        }

        public static WriteDataWrapper createForKeyList(Type type, List<String> keyList, ContextLogger logger) {
            WriteDataWrapper wdw = new WriteDataWrapper(type, logger);
            return wdw.setKeysForUpdate(new HashSet<String>(keyList));
        }

        public static WriteDataWrapper createForObjectList(Type type, List<String> objectsList, ContextLogger logger) {
            WriteDataWrapper wdw = new WriteDataWrapper(type, logger);
            return wdw.setObjectsForUpdate(objectsList);
        }

        public static WriteDataWrapper createForWriteBatch(Type type, WriteBatch writeBatch, ContextLogger logger) {
            WriteDataWrapper wdw = new WriteDataWrapper(type, logger);
            return wdw.setWriteBatch(writeBatch);
        }

        /**
         * The WriteResult returned from TLDB following a CU operation.
         *
         * @param val the WriteResult
         * @return this WriteDataWrapper instance
         */
        public WriteDataWrapper setWriteResult(WriteResult val) {
            this.writeResult = val;
            return this;
        }

        public WriteResult getWriteResult() {
            return this.writeResult;
        }

        public WriteDataWrapper setDeleteResult(DeleteResult val) {
            this.deleteResult = val;
            return this;
        }

        public DeleteResult getDeleteResult() {
            return this.deleteResult;
        }

        public BatchWriteResult getBatchWriteResult() {
            return batchWriteResult;
        }

        public WriteDataWrapper setBatchWriteResult(BatchWriteResult batchWriteResult) {
            this.batchWriteResult = batchWriteResult;
            return this;
        }

        /**
         * Uses the supplied List to set the keys being updated.
         *
         * @param keysForUpdate the list of keys being updated
         * @return this instance, after setting the keysForUpdate
         */
        public WriteDataWrapper setKeysForUpdate(Set<String> keysForUpdate) {
            this.keysForUpdate = keysForUpdate.stream().map(s -> toEffectiveKey(s)).collect(Collectors.toSet());
            return this;
        }

        public Set<String> getKeysForUpdate() {
            return keysForUpdate;
        }

        public WriteBatch getWriteBatch() {
            return writeBatch;
        }

        /**
         * Sets the writeBatch being processed, and populates the keysForUpdate
         * so it contains the set of keys being updated in the current call.
         *
         * @param writeBatch the writeBatch
         * @return this instance, after setting the writeBatch
         */
        public WriteDataWrapper setWriteBatch(WriteBatch writeBatch) {
            this.writeBatch = writeBatch;
            TLDBWriteBatch tldbWriteBatch = ((WriteBatchImpl) writeBatch).toTLDBWriteBatch();
            Map<String, DataWrapper> dataWrapperMap = ((TLDBWriteBatchImpl)tldbWriteBatch).getBatch();
            setObjectsForUpdate(dataWrapperMap.values().stream().map(dw -> dw.getData()).collect(Collectors.toList()));
            return this;
        }

        private WriteDataWrapper setObjectsForUpdate(List<String> objectsForUpdateAsJson) {
            this.objectsForUpdateAsJson = objectsForUpdateAsJson;
            objectsForUpdateAsJson.stream().forEachOrdered(s -> addKeyForUpdate(WvUtils.getEffectiveKey(s)));
            return this;
        }

        private void addKeyForUpdate(String key) {
            if (StringUtils.isEmpty(key)) {
                logger.debug("skipping un-populated key, this can happen when inserting new docs that have "
                                     + "no key yet");
                return;
            }
            if (logger.isDebugEnabled()) {
                logger.debug("adding key {} to the list of updated documents",key);
            }
            keysForUpdate.add(key);
        }
    }
}
