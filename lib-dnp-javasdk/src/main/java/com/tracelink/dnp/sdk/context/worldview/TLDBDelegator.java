package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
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
import com.tracelink.dnp.api.exceptions.CacheLockAcquisitionException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.LowerSchemaVersionException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.NotUniqueException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemaRepoObserver;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBPagingInfoMap;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewBatchWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.NoOpRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.ReadResultEntryCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBDataLoader;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader;
import com.tracelink.dnp.sdk.context.worldview.utils.ContextUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.admin.TLDBAdminClientRxImpl;
import com.tracelink.wv.client.api.TLDBAdminClientRx;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.client.database.TLDatabaseRxImpl;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.client.exception.WvDbException;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.client.exception.WvWriteException;
import com.tracelink.wv.client.schemaSource.GlobalSchemaManager;
import com.tracelink.wv.utils.common.exception.LuceneInternalIndexNameMissingException;
import com.tracelink.wv.utils.common.internal.communication.CommunicationChannelFactory;
import com.tracelink.wv.utils.common.internal.communication.DataWrapper;
import com.tracelink.wv.utils.common.model.misc.ConsistencyMode;
import com.tracelink.wv.utils.common.model.query.QueryWithScope;
import com.tracelink.wv.utils.common.model.query.terms.FtsTerm;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.schema.IndexDef;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.ServerSchemaManager;
import com.tracelink.wv.utils.common.util.DbUtils;
import com.tracelink.wv.utils.common.util.QueryUtils;
import com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import com.tracelink.wvcache.CacheException;
import com.tracelink.wvcache.LockAcquisitionException;
import com.tracelink.wvcache.rx.datacache.LoadedData;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import javax.persistence.PersistenceException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.Objects;
import java.util.Iterator;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.SchemasRepo.RELATIONSHIPS_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.TYPES_KEY;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.WriteDataWrapper.Type.BATCH;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.WriteDataWrapper.Type.DELETE;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.WriteDataWrapper.Type.INSERT;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.WriteDataWrapper.Type.SAVE;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.BATCH_WRITE_INVALIDATE_SCOPES;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.BATCH_WRITE_WV_CLIENT_SAVE_MANY;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.INSERT_MANY_CREATE_BATCH;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.INSERT_MANY_INVALIDATE_SCOPES;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.INSERT_MANY_WV_CLIENT_SAVE_MANY;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.INSERT_ONE_CREATE_BATCH;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.INSERT_ONE_INVALIDATE_SCOPES;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.INSERT_ONE_WV_CLIENT_SAVE_MANY;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.SAVE_MANY_INVALIDATE_SCOPES;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.SAVE_MANY_SAVE_BATCH;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.SAVE_MANY_WV_CLIENT_SAVE_MANY;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.SAVE_ONE_INVALIDATE_SCOPES;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.SAVE_ONE_SAVE_BATCH;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.SAVE_ONE_WV_CLIENT_SAVE_MANY;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_BATCH_WRITE_WITH_DB_REQUEST;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_FAILED_GET_ONE_WITHOUT_CACHE;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_FAILED_GET_ONE_WITH_CACHE;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_WITHOUT_CACHE_TIME;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_ONE_WITH_CACHE_TIME;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_MANY_WITH_DB_REQUEST;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_ONE_WITH_DB_REQUEST;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_MANY_WITH_DB_REQUEST;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_SAVE_ONE_WITH_DB_REQUEST;
import static com.tracelink.wv.utils.common.util.DnpQueryUtils.getModifiedQuery;
import static com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils.toEffectiveKeys;

public class TLDBDelegator implements SchemaRepoObserver {

    private final String appName;
    private final String dbName;
    private final String dataspace;
    private final ModuleContext moduleContext;
    private final Vertx vertx;
    private final ContextLogger defaultLogger;
    private TLDatabaseRx internalDatabase;
    private TLDBClientRxCacheAdapter cacheAdapter;
    protected TLDBMetricRegistry tldbMetricRegistry;
    private static final TLDBClientRxCacheAdapter DEFAULT_CACHE_ADAPTER = new NoOpRxCacheAdapter();
    private static final ObjectMapper OBJ_MAPPER = new ObjectMapper();
    private static ServerSchemaManager serverSchemaManager = GlobalSchemaManager.getInstance();
    public static final Integer DEFAULT_DELETE_MANY_LIMIT = 10000;
    public static final Integer WARN_DELETE_MANY_LIMIT = 1000;

    // when cache is enabled and memcached client fails with any of these errors, fallback to TLDB for read operations
    private static final List<CacheException.Code> CACHE_FALLBACK_ERRORS = List.of(CacheException.Code.SERVER_BUSY,
            CacheException.Code.SERVER_UNREACHABLE, CacheException.Code.SERVER_OTHERS, CacheException.Code.UNKNOWN);

    Map<String,Set<String>> luceneInternalIndexFieldName = new HashMap<String, Set<String>>();
    Map<String,Set<String>> schemaWithSubtype = new HashMap<String, Set<String>>();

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
        tldbMetricRegistry = new TLDBMetricRegistry(TLDBDelegator.class, moduleContext);
    }

    public Vertx getVertx() {
        return this.vertx;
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
                    return SchemaUtils.toRegistryInfoList(schemas).toSingle()
                            .flatMap(infoList -> insertSchema(db, infoList, logger)
                                    .map(writeResults -> {
                                        logger.info("Loaded {} schemas to TLDB for app {} in dataspace {}",
                                                schemas.size(), appName, dataspace);
                                        for (var schemaRegistryInfo: infoList) {
                                            populateLuceneFields(schemaRegistryInfo);
                                        }
                                        return db;
                                    })) // Return both results

                            .doOnError(e -> logger.error("error in loading schema for app {} in dataspace {}.",
                                    appName, dataspace, e));
                }
            });

        } else {
            logger.warn("appName is not assigned for {}, will skip schema loading.", dbName);
            return Single.just(db);
        }
    }

    private void populateLuceneFields(SchemaRegistryInfo schemaRegistryInfo) {
        Optional<Schema> schemaObj =
                serverSchemaManager.getSchema(schemaRegistryInfo);
        schemaObj.ifPresent(value -> {
            var luceneIndexList = new HashSet<String>();
            var luceneIndexDef = value.getLuceneInternalIndexName2IndexDefMap();
            var luceneIndex = value.getLuceneInternalIndexNameMap();
            luceneIndex.forEach((key,value1) -> {
                IndexDef indexDef = luceneIndexDef.get(value1);
                List<String> indexDefFields = indexDef.getFields();
                List<String> indexList = indexDefFields.stream()
                        .map(fields -> fields.substring(1))
                        .collect(Collectors.toList());
                luceneIndexList.addAll(indexList);
            });
            String key = createKey(value.getSchemaId(), Long.valueOf(value.getSchemaVersion()));
            defaultLogger.debug("SchemaID {} with these luceneIndexList is stored {} ", key, luceneIndexList);
            luceneInternalIndexFieldName.put(key, luceneIndexList);
            schemaWithSubtype.put(key, new HashSet<String>());
        });


    }

    private String createKey(String schemaId, Long schemaVersion) {
        return schemaId + "#" + schemaVersion;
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
            com.tracelink.wv.utils.common.model.context.WriteContext writeContext =
                    new com.tracelink.wv.utils.common.model.context.WriteContext(logger.createChildLogger());
            return worldviewClientRx.createDbRx(dbConfig, writeContext)
                    .observeOn(Schedulers.io())
                    .doOnSuccess(db -> {
                        internalDatabase = db;
                        enableMetrics(internalDatabase);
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
            TLDatabaseRx db,
            Triple<String, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params) {
        return wrapInMetricsSingle(insertOneWithDbInternal(db,params),
                TOTAL_INSERT_ONE_WITH_DB_REQUEST);
    }

    private Single<WriteResult> insertOneWithDbInternal(
            TLDatabaseRx db,
            Triple<String, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params) {
        return Single.fromCallable(() -> WriteDataWrapper
                        .createForObjectList(INSERT, List.of(params.getLeft()), defaultLogger))
                .flatMap(dw -> Single.just(createWriteBatch())
                        .flatMap(batch -> {
                            var action = invalidateScopes(db, dw, batch, params.getMiddle(),
                                    new ReadResultEntryCache());
                            return wrapInMetricsSingle(action, INSERT_ONE_INVALIDATE_SCOPES);
                        })
                        .flatMap(batch -> {
                            var action = batch.create(dw.objectsForUpdateAsJson).toSingle();
                            return wrapInMetricsSingle(action,
                                    INSERT_ONE_CREATE_BATCH);
                        })
                        .map(dw::setWorkingBatch)
                )
                .flatMap(dw -> {
                    var action = db.saveMany(((WriteBatchImpl) dw.workingBatch).toTLDBWriteBatch(),
                            ContextUtils.getChildWriteContext(params.getRight()));
                    return  wrapInMetricsSingle(action, INSERT_ONE_WV_CLIENT_SAVE_MANY)
                            .map(bwr -> new WorldviewWriteResultImpl(bwr, true))
                            .map(res -> (WriteResult) res)
                            .map(wr -> dw.setWriteResult(wr));
                }
                )
                .flatMap(dw -> Single.just(dw.getWriteResult()))
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private void enableMetrics(TLDatabaseRx db) {
        MetricClient metricClient = DefaultMetricRegistry.instance(this.moduleContext);
        if (metricClient != null) {
            db.withMetricClient(metricClient);
        }
    }

    Single<List<String>> getDocumentsAsStrings(TLDatabaseRx db,
                                               List<String> pks,
                                               ContextLogger logger,
                                               com.tracelink.wv.utils.common.model.context.WriteContext context) {
        if (pks.isEmpty()) {
            return Single.just(List.of());
        }
        com.tracelink.wv.utils.common.model.context.ReadContext rc = genInternalReadContext(context);
        return getManyWithDbOnly(db, toEffectiveKeys(pks), rc)
                .observeOn(Schedulers.io())
                .flatMap(rr -> Single.just(rr.documents().stream()
                                     .map(rre -> rre.payload().get()).collect(Collectors.toList())));
    }

    private Single<List<String>> getScopeKeysForPayloads(TLDatabaseRx db, List<String> payloads,
                                                         Map<String, String> primaryKeyContextualOwnerIdMap,
                                                         ReadResultEntryCache readResultEntryCache) {
        List<String> allPayloads = new ArrayList<>(payloads);
        if (readResultEntryCache != null && readResultEntryCache.cacheSize() != 0) {
            //Meaning the request is for either update
            for (String readResultPk : readResultEntryCache.keySet()) {
                ReadResultEntry readResultEntry = readResultEntryCache.get(readResultPk);
                if (readResultEntry == null) {
                    continue;
                }
                Optional<String> payload = readResultEntry.payload();
                payload.ifPresent(allPayloads::add);
            }
        }
        return Observable.fromIterable(allPayloads)
                .flatMapSingle(payload -> db.getScopeIndexesFromPayload(payload,
                        WvUtils.QUERY_SCOPE_SCHEMA_ID, primaryKeyContextualOwnerIdMap))
                .observeOn(Schedulers.io())
                .flatMapIterable(l -> l)
                .toList();
    }

    private static String getNewQueryCacheScopeObject(String schemaId, String id) {
        //TODO: use SchemaUtils.getNewQueryCacheScopeObject(WvUtils.QUERY_SCOPE_SCHEMA_ID, pk); when updated
        ObjectNode objectNode = OBJ_MAPPER.createObjectNode();
        objectNode.put("schemaId", schemaId);
        objectNode.put("schemaVersion", 1);
        objectNode.put("dataVersion", 0);
        objectNode.put("id", id);
        objectNode.put("objectType", schemaId);
        objectNode.putObject("data");
        return objectNode.toString();
    }

    private Single<WriteBatch> addScopeKeyUpdates(WriteBatch batch, List<String> scopeKeys) {
        if (CollectionUtils.isNotEmpty(scopeKeys)) {
            WriteOptions writeOptions = new WriteOptions();
            writeOptions.setSkipVerChk(true);
            writeOptions.setCreateIfNotExist(true);
            return Observable.fromIterable(scopeKeys)
                    .flatMap(qsk -> {
                        String pk = qsk.replaceAll(":v[0-9]+.json:",":");
                        String qcso = getNewQueryCacheScopeObject(WvUtils.QUERY_SCOPE_SCHEMA_ID, pk);
                        return Observable.just(qcso);
                    }).distinct()
                    .toList()
                    .flatMap(list -> batch.update(list, writeOptions).toSingle());
        }
        return Single.just(batch);
    }

    private Single<WriteBatch> invalidateScopes(TLDatabaseRx db, WriteDataWrapper dataWrapper, WriteBatch batch,
                                                Map<String, String> primaryKeyContextualOwnerIdMap,
                                                ReadResultEntryCache readResultEntryCache) {

        return Single.just(batch)
                .flatMap(bat ->
                        getScopeKeysForPayloads(db, dataWrapper.objectsForUpdateAsJson, primaryKeyContextualOwnerIdMap,
                                readResultEntryCache)
                                .flatMap(scopekeys -> addScopeKeyUpdates(batch, scopekeys)));
    }

    /*
     * invalidate cache entries and save payload to the db
     */
    private Single<WriteResult> saveOneWithDb(
            TLDatabaseRx db,
            Triple<String, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params,
            Map<String,String> idToOperationMap, ReadResultEntryCache readResultEntryCache) {
        var action = saveOneWithDbInternal(db,params,idToOperationMap, readResultEntryCache);
        return wrapInMetricsSingle(action, TOTAL_SAVE_ONE_WITH_DB_REQUEST);

    }

    private Single<WriteResult> saveOneWithDbInternal(
            TLDatabaseRx db,
            Triple<String, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params,
            Map<String,String> idToOPerationMap, ReadResultEntryCache readResultEntryCache) {
        WriteOptions writeOptions = new WriteOptions();
        writeOptions.setCreateIfNotExist(true);
        writeOptions.setSkipVerChk(params.getRight().isSkipVerChk());
        defaultLogger.debug("SaveOneWithDbInternal called with idToOPerationMap: {}",idToOPerationMap);
        return Single.fromCallable(() -> {
            WriteDataWrapper dataWrapper = WriteDataWrapper.createForObjectList(SAVE, List.of(params.getLeft()),
                    defaultLogger);
            return dataWrapper;
        })
                .flatMap(dw -> Single.just(createWriteBatch())
                        .flatMap(batch -> {
                            var action = invalidateScopes(db, dw, batch, params.getMiddle(), readResultEntryCache);
                            return  wrapInMetricsSingle(action, SAVE_ONE_INVALIDATE_SCOPES);
                        })
                        .flatMap(batch -> {
                            var action = batch.save(dw.objectsForUpdateAsJson, writeOptions).toSingle();
                            return wrapInMetricsSingle(action,
                                    SAVE_ONE_SAVE_BATCH);
                        })
                        .map(dw::setWorkingBatch)
                )
                .flatMap(dw -> {
                    var action = db.saveMany(((WriteBatchImpl) dw.workingBatch).toTLDBWriteBatch(),
                            ContextUtils.getChildWriteContext(params.getRight()),idToOPerationMap);
                    return wrapInMetricsSingle(action,
                            SAVE_ONE_WV_CLIENT_SAVE_MANY)
                            .map(bwr -> new WorldviewWriteResultImpl(bwr, true))
                            .map(res -> (WriteResult) res)
                            .map(dw::setWriteResult);
                }
                )
                .flatMap(dw -> Single.just(dw.getWriteResult()))
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<DeleteResult> deleteOneWithDb(
            TLDatabaseRx db,
            Triple<String, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params) {
        return Single.fromCallable(() ->
                WriteDataWrapper.createForKeyList(WriteDataWrapper.Type.DELETE,
                        List.of(params.getLeft()),
                        defaultLogger))
                .flatMap(dw -> loadDocumentsForDelete(db, dw, defaultLogger, params.getRight()))
                .flatMap(dw -> Single.just(createWriteBatch())
                        //For delete the jsons already get set in DataWrapper from loadDocumentsForDelete,
                        // so passing empty cache
                        .flatMap(batch -> invalidateScopes(db, dw, batch, params.getMiddle(),
                                new ReadResultEntryCache()))
                        .flatMap(batch -> batch.delete(List.copyOf(dw.keysForUpdate)).toSingle())
                        .map(dw::setWorkingBatch)
                )
                .flatMap(dw -> db.saveMany(((WriteBatchImpl) dw.workingBatch).toTLDBWriteBatch(),
                        ContextUtils.getChildWriteContext(params.getRight()))
                        .map(WorldviewDeleteResultImpl::new)
                        .map(res -> (DeleteResult) res)
                        .map(dw::setDeleteResult)
                )
                .flatMap(dw -> Single.just(dw.getDeleteResult()))
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }


    private Single<ReadResult> getOneWithDbOnly(
            TLDatabaseRx db, String key, com.tracelink.wv.utils.common.model.context.ReadContext readContext) {
        return tldbMetricRegistry.getTimer(TOTAL_GET_ONE_WITHOUT_CACHE_TIME)
                .record(() -> db.getOne(toEffectiveKey(key), ContextUtils.getChildReadContext(readContext))
                 .map(WorldviewReadResultImpl::new)
                 .map(res -> (ReadResult) res)
                 .onErrorResumeNext(throwable -> {
                     tldbMetricRegistry
                             .getCounter(TOTAL_FAILED_GET_ONE_WITHOUT_CACHE)
                             .increment();
                     return TLDBDelegator.toSingleDnpException(throwable);
                 }));
    }

    private Map<String,String> toDocumentsAsJson(List<ReadResultEntry> docs) {
        return docs.stream().collect(Collectors.toMap(d -> d.primaryKey().get(),
                                                      Json::encode));
    }

    private Map<String,String> toKeysToSchemaIds(List<ReadResultEntry> docs) {
        return docs.stream()
                .map(d -> Pair.of(d, d.primaryKey().get().split("#")))
                .filter(pair -> pair.getRight().length == 2)
                .collect(Collectors.toMap(pair -> pair.getLeft().primaryKey().get(),
                        pair -> DbUtils.removeSchemaVersionFromSchemaId(pair.getRight()[0]))
                );
    }

    /*
     * Creates a data-loader for use with the memcache getWithLoad.
     */
    private TLDBDataLoader createDataLoader(TLDatabaseRx db,
                                            com.tracelink.wv.utils.common.model.context.ReadContext readContext) {
        return new TLDBDataLoader(cacheAdapter.getWvCacheConfig()) {

            @Override
            public Single<LoadedData> load(Set<String> keys) {
                defaultLogger.debug("DataLoader: getting {} records from db", keys.size());
                return db.getMany(toEffectiveKeys(List.copyOf(keys)),
                                  ContextUtils.getChildReadContext(readContext))
                        .observeOn(Schedulers.io())
                        .map(WorldviewReadResultImpl::new)
                        .doOnSuccess(rr -> {
                            this.setReadResult(rr);
                        })
                        .doOnSuccess(rr -> defaultLogger.debug("DataLoader fetched {} from db", rr.documents().size()))
                        .flatMap(rr -> Single.just(new LoadedData(toDocumentsAsJson(rr.documents()),
                                 toKeysToSchemaIds(rr.documents()))))
                        .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
            }
        };
    }

    private Single<ReadResult> getOneWithCacheAndDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.utils.common.model.context.ReadContext> params) {

        var key = params.getLeft();
        var readContext = params.getRight();
        TLDBDataLoader loader = createDataLoader(db, readContext);
        return tldbMetricRegistry.getTimer(TOTAL_GET_ONE_WITH_CACHE_TIME)
                .record(() -> cacheAdapter.getWithLoader(toEffectiveKey(key), loader, defaultLogger, readContext)
                .onErrorResumeNext(throwable -> {
                    tldbMetricRegistry.getCounter(TOTAL_FAILED_GET_ONE_WITH_CACHE)
                            .increment();
                    // if memcached server has issues, fallback to DB
                    if (shouldFallbackToTLDB(throwable)) {
                        return getOneWithDbOnly(db, key, readContext);
                    } else {
                        return TLDBDelegator.toSingleDnpException(throwable);
                    }
                }));
    }

    /*
     * Returns one ReadResult or an error.
     *
     * If the data cache IS enabled, an attempt to get the record from the
     * cache is made. If found, it is returned wrapped in a fabricated ReadResult. If not found in the cache,
     * the record is read from the underlying DB and returned to the caller in a ReadResult.
     *
     */
    private Single<ReadResult> getOneWithDb(
            TLDatabaseRx db, Pair<String, com.tracelink.wv.utils.common.model.context.ReadContext> params) {
        if (cacheAdapter.isDataCacheEnabled()) {
            return getOneWithCacheAndDb(db, params);
        }
        return getOneWithDbOnly(db, params.getLeft(), params.getRight());
    }

    private Single<ReadResult> getByIdWithCacheAndDb(
            TLDatabaseRx db, Triple<String, Set<String>,
            com.tracelink.wv.utils.common.model.context.ReadContext> params) {
        var id = params.getLeft();
        var readContext = params.getRight();
        List<String> effectivePks = params.getMiddle().stream()
                .map(WorldviewDatabaseUtils::toEffectiveSchemaId)
                .map(schemaId -> schemaId + "#" + id)
                .collect(Collectors.toList());

        Try<Boolean> validation = Try.of(
                () -> {
                    validate(!id.isEmpty() && CollectionUtils.isNotEmpty(params.getMiddle()), "Id cannot be empty");
                    return true;
                }
        );

        if (validation.isFailure()) {
            defaultLogger.error("invalid getById request.", validation.getCause());
            return toSingleDnpException(new WvReadException(WvReadException.Code.VALIDATION_ERROR,
                    "invalid getById request", validation.getCause()));
        }

        TLDBDataLoader loader = createDataLoader(db, readContext);

        return cacheAdapter.getWithLoader(Set.copyOf(toEffectiveKeys(effectivePks)), loader, defaultLogger, readContext)
                .onErrorResumeNext(throwable -> {
                    // if memcached server has issues, fallback to DB
                    if (shouldFallbackToTLDB(throwable)) {
                        return getByIdWithDbOnly(db, params);
                    } else {
                        return TLDBDelegator.toSingleDnpException(throwable);
                    }
                });
    }

    private Single<ReadResult> getByIdWithDbOnly(
            TLDatabaseRx db, Triple<String, Set<String>,
            com.tracelink.wv.utils.common.model.context.ReadContext> params) {
        String id = params.getLeft();
        Set<String> effectiveSchemaIds = params.getMiddle().stream()
                .map(WorldviewDatabaseUtils::toEffectiveSchemaId)
                .collect(Collectors.toSet());
        return db.getById(id, effectiveSchemaIds, ContextUtils.getChildReadContext(params.getRight()))
                .map(WorldviewReadResultImpl::new)
                .map(res -> (ReadResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<ReadResult> getByIdWithDb(
            TLDatabaseRx db,
            Triple<String, Set<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params) {
        if (cacheAdapter.isDataCacheEnabled()) {
            return getByIdWithCacheAndDb(db,params);
        }
        return getByIdWithDbOnly(db,params);
    }

    /*
     * Attempts to read a list of pks from the db and returns the results as a Maybe.
     */
    private Single<ReadResult> getManyWithDbOnly(
            TLDatabaseRx db, List<String> pkList, com.tracelink.wv.utils.common.model.context.ReadContext readContext) {
        return db.getMany(toEffectiveKeys(pkList), ContextUtils.getChildReadContext(readContext))
                .map(WorldviewReadResultImpl::new)
                .map(res -> (ReadResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<ReadResult> getManyWithCacheAndDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params) {

        var keys = params.getLeft();
        var readContext = params.getRight();

        Try<Boolean> validation = Try.of(
                () -> {
                    validate(CollectionUtils.isNotEmpty(keys), "keys cannot be empty");
                    return true;
                }
        );
        if (validation.isFailure()) {
            defaultLogger.error("invalid getMany request.", validation.getCause());
            return toSingleDnpException(new WvReadException(WvReadException.Code.VALIDATION_ERROR,
                    "invalid getMany request", validation.getCause()));
        }

        TLDBDataLoader loader = createDataLoader(db, readContext);

        return cacheAdapter.getWithLoader(Set.copyOf(toEffectiveKeys(keys)),loader, defaultLogger, readContext)
                .onErrorResumeNext(throwable -> {
                    // if memcached server has issues, fallback to DB
                    if (shouldFallbackToTLDB(throwable)) {
                        return getManyWithDbOnly(db, keys, readContext);
                    } else {
                        return TLDBDelegator.toSingleDnpException(throwable);
                    }
                });
    }

    private static void validate(boolean isSatisfied, String errMsg) {
        if (!isSatisfied) {
            throw new PersistenceException(errMsg);
        }
    }

    /*
     * Attempts to read a list of pks from both the cache (if enabled) and the db, returns the results as a Single.
     * If the dataCache is not enabled, then the cache is bypassed and results will come from db only.
     */
    private Single<ReadResult> getManyWithDb(
            TLDatabaseRx db, Pair<List<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params) {
        if (cacheAdapter.isDataCacheEnabled()) {
            return getManyWithCacheAndDb(db, params);
        }
        return getManyWithDbOnly(db, params.getLeft(), params.getRight());
    }

    private Single<WriteResult> insertManyWithDb(
            TLDatabaseRx db,
            Triple<List<String>, Map<String, String>,
                    com.tracelink.wv.utils.common.model.context.WriteContext> params) {
        var action = insertManyWithDbInternal(db,params);
        return wrapInMetricsSingle(action,
                TOTAL_INSERT_MANY_WITH_DB_REQUEST);
    }

    private Single<WriteResult> insertManyWithDbInternal(
            TLDatabaseRx db,
            Triple<List<String>, Map<String, String>,
                    com.tracelink.wv.utils.common.model.context.WriteContext> params) {
        return Single.fromCallable(() -> WriteDataWrapper.createForObjectList(INSERT, params.getLeft(), defaultLogger))
                .flatMap(dw -> Single.just(createWriteBatch())
                        .flatMap(batch -> {
                            var action = invalidateScopes(db, dw, batch, params.getMiddle(),
                                    new ReadResultEntryCache());
                            return wrapInMetricsSingle(action, INSERT_MANY_INVALIDATE_SCOPES);
                        })
                        .flatMap(batch -> {
                            var action = batch.create(dw.objectsForUpdateAsJson).toSingle();
                            return wrapInMetricsSingle(action, INSERT_MANY_CREATE_BATCH);
                        })
                        .map(dw::setWorkingBatch)
                )
                .flatMap(dw -> {
                            var action = db.saveMany(((WriteBatchImpl) dw.workingBatch).toTLDBWriteBatch(),
                                    ContextUtils.getChildWriteContext(params.getRight()));
                            return wrapInMetricsSingle(action, INSERT_MANY_WV_CLIENT_SAVE_MANY)
                            .map(bwr -> new WorldviewWriteResultImpl(bwr, true))
                            .map(res -> (WriteResult) res)
                            .map(dw::setWriteResult);
                }
                )
                .flatMap(dw -> Single.just(dw.getWriteResult()))
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<WriteResult> saveManyWithDbInternal(
            TLDatabaseRx db,
            Triple<List<String>, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params,
            ReadResultEntryCache readResultEntryCache) {

        return Single.fromCallable(() -> WriteDataWrapper.createForObjectList(SAVE, params.getLeft(), defaultLogger))
                .flatMap(dw -> Single.just(createWriteBatch())
                        .flatMap(batch -> {
                            var action = invalidateScopes(db, dw, batch, params.getMiddle(), readResultEntryCache);
                            return wrapInMetricsSingle(action, SAVE_MANY_INVALIDATE_SCOPES);
                        })
                        .flatMap(batch -> {
                            var action = batch.save(dw.objectsForUpdateAsJson).toSingle();
                            return wrapInMetricsSingle(action, SAVE_MANY_SAVE_BATCH);
                        })
                        .map(dw::setWorkingBatch)
                )
                .flatMap(dw -> {
                    var action = db.saveMany(((WriteBatchImpl) dw.workingBatch).toTLDBWriteBatch(),
                            ContextUtils.getChildWriteContext(params.getRight()));
                    return wrapInMetricsSingle(action,
                    SAVE_MANY_WV_CLIENT_SAVE_MANY)
                    .map(bwr -> new WorldviewWriteResultImpl(bwr, true))
                    .map(res -> (WriteResult) res)
                    .map(dw::setWriteResult);
                }
                )
                .flatMap(dw -> Single.just(dw.getWriteResult()))
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<WriteResult> saveManyWithDb(
            TLDatabaseRx db,
            Triple<List<String>, Map<String, String>,
                    com.tracelink.wv.utils.common.model.context.WriteContext> params,
            ReadResultEntryCache readResultEntryCache) {
        var action = saveManyWithDbInternal(db,params, readResultEntryCache);
        return wrapInMetricsSingle(action, TOTAL_SAVE_MANY_WITH_DB_REQUEST);
    }

    private Single<WriteDataWrapper> loadDocumentsForDelete(TLDatabaseRx db,
                                                            WriteDataWrapper dataWrapper,
                                                            ContextLogger logger,
                                                            com.tracelink.wv.utils.common.model.context
                                                                    .WriteContext ctx) {
        logger.debug("loadDocumentsForDelete: start");
        if (dataWrapper.type == BATCH) {
            TLDBWriteBatch tldbWriteBatch = ((WriteBatchImpl) dataWrapper.batchForUpdate).toTLDBWriteBatch();
            Map<String, DataWrapper> dataWrapperMap = ((TLDBWriteBatchImpl) tldbWriteBatch).getBatch();
            List<String> deletes = dataWrapperMap.values().stream().filter(
                    DataWrapper::isDeleted).map(DataWrapper::getKey).collect(Collectors.toList());
            logger.debug("loadDocumentsForDelete: batch: {} docs for delete", deletes.size());
            return getDocumentsAsStrings(db,
                    deletes,
                    defaultLogger,
                    ctx)
                    .flatMap(ls -> Single.just(dataWrapper.addObjectsForUpdate(ls)));
        } else {
            logger.debug("loadDocumentsForDelete: {} docs for delete", dataWrapper.getKeysForUpdate().size());
            return getDocumentsAsStrings(db,
                    List.copyOf(dataWrapper.getKeysForUpdate()),
                    defaultLogger,
                    ctx)
                    .flatMap(ls -> Single.just(dataWrapper.setObjectsForUpdate(ls)));
        }
    }

    private Single<DeleteResult> deleteManyWithDb(
            TLDatabaseRx db,
            Triple<List<String>, Map<String, String>,
                    com.tracelink.wv.utils.common.model.context.WriteContext> params) {
        return Single.fromCallable(() -> WriteDataWrapper.createForKeyList(DELETE, params.getLeft(), defaultLogger))
                .flatMap(dw -> loadDocumentsForDelete(db, dw, defaultLogger, params.getRight()))
                .flatMap(dw -> Single.just(createWriteBatch())
                        //For delete the jsons already get set in DataWrapper from loadDocumentsForDelete,
                        // so passing empty cache
                        .flatMap(batch -> invalidateScopes(db, dw, batch, params.getMiddle(),
                                new ReadResultEntryCache()))
                        .flatMap(batch -> batch.delete(List.copyOf(dw.keysForUpdate)).toSingle())
                        .map(dw::setWorkingBatch)
                )
                .flatMap(dw -> db.saveMany(((WriteBatchImpl) dw.workingBatch).toTLDBWriteBatch(),
                        ContextUtils.getChildWriteContext(params.getRight()))
                        .map(WorldviewDeleteResultImpl::new)
                        .map(res -> (DeleteResult) res)
                        .map(dw::setDeleteResult)
                )
                .flatMap(dw -> Single.just(dw.getDeleteResult()))
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<BatchWriteResult> batchWriteWithDb(
            TLDatabaseRx db,
            Triple<WriteBatch, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params,
            ReadResultEntryCache readResultEntryCache) {
        var action = batchWriteWithDbInternal(db,params, readResultEntryCache);
        return wrapInMetricsSingle(action, TOTAL_BATCH_WRITE_WITH_DB_REQUEST);
    }

    private Single<BatchWriteResult> batchWriteWithDbInternal(
            TLDatabaseRx db,
            Triple<WriteBatch, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params,
            ReadResultEntryCache readResultEntryCache) {
        return Single.fromCallable(() -> WriteDataWrapper.createForWriteBatch(BATCH, params.getLeft(), defaultLogger))
                .flatMap(dw -> loadDocumentsForDelete(db, dw, defaultLogger, params.getRight()))
                .flatMap(dw -> {
                    var action = invalidateScopes(db, dw, dw.batchForUpdate, params.getMiddle(), readResultEntryCache);
                    return  wrapInMetricsSingle(action, BATCH_WRITE_INVALIDATE_SCOPES).map(dw::setWorkingBatch);
                }
                )
                .flatMap(dw -> {
                    var action = db.saveMany(((WriteBatchImpl) dw.workingBatch).toTLDBWriteBatch(),
                            ContextUtils.getChildWriteContext(params.getRight()));
                    return wrapInMetricsSingle(action, BATCH_WRITE_WV_CLIENT_SAVE_MANY)
                    .map(bwr -> new WorldviewBatchWriteResultImpl(bwr, true))
                    .map(dw::setBatchWriteResult);
                }
                )
                .flatMap(dw -> Single.just(dw.getBatchWriteResult()))
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<ReadResult> scanWithDb(
            TLDatabaseRx db, Pair<Pair<String, Integer>,
            com.tracelink.wv.utils.common.model.context.ReadContext> params) {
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
    private boolean isTrueQueryCacheEnabled(List<String> queryScopes) {
        return cacheAdapter.isQueryCacheEnabled()
                && CollectionUtils.isNotEmpty(queryScopes);
    }

    private boolean isDataCacheEnabled() {
        return cacheAdapter.isDataCacheEnabled();
    }

    private Single<ReadResult> queryWithDb(TLDatabaseRx db,
                                           Triple<com.tracelink.wv.utils.common.model.query.QueryWithScope,
                                                   com.tracelink.wv.utils.common.model.context.ReadContext,
                                                   List<String>> params) {
        // retaining original query
        List<String> originalIndexScopes = new ArrayList<>();
        originalIndexScopes.addAll(params.getLeft().getIndexScopes());
        com.tracelink.wv.utils.common.model.query.Query originalQuery =
                com.tracelink.wv.utils.common.model.query.Query.fromJson(params.getLeft().toJson());
        QueryWithScope originalQueryWithScope = new QueryWithScope(originalQuery);
        originalQueryWithScope.setIndexScopes(originalIndexScopes);

        // retaining original keyOnly value
        boolean originalKeyOnly = params.getMiddle().isKeyOnly();

        defaultLogger.debug("TLDBDelegator#queryWithDb isTrueQueryCacheEnabled(params.getRight()): {}, "
                        + "cacheAdapter.isQueryCacheEnabled(): {}, params.getRight(): {}, isDataCacheEnabled(): {}",
                isTrueQueryCacheEnabled(params.getRight()),
                cacheAdapter.isQueryCacheEnabled(),
                params.getRight(),
                isDataCacheEnabled());
        if (isTrueQueryCacheEnabled(params.getRight())) {
            return queryWithTrueQueryCache(db, params.getLeft(), params.getMiddle(), params.getRight())
                    .onErrorResumeNext(throwable -> {
                        // if memcached server has issues, fallback to DB
                        if (shouldFallbackToTLDB(throwable)) {
                            // the earlier call may have modified the query and keyOnly values
                            // setting them back to their original values
                            params.getMiddle().setKeyOnly(originalKeyOnly);
                            return queryWithDbOnly(db, originalQueryWithScope, params.getMiddle());
                        } else {
                            return TLDBDelegator.toSingleDnpException(throwable);
                        }
                    });
        } else if (isDataCacheEnabled()) {
            //For queries when QueryCache is not enabled and query is for keys only, better to go with db only.
            if (originalKeyOnly) {
                return queryWithDbOnly(db, params.getLeft(), params.getMiddle());
            }
            return queryWithCacheAndDb(db, params.getLeft(), params.getMiddle())
                    .onErrorResumeNext(throwable -> {
                        // if memcached server has issues, fallback to DB
                        if (shouldFallbackToTLDB(throwable)) {
                            // the earlier call may have modified the query and keyOnly values
                            // setting them back to their original values
                            params.getMiddle().setKeyOnly(originalKeyOnly);
                            return queryWithDbOnly(db, originalQueryWithScope, params.getMiddle());
                        } else {
                            return TLDBDelegator.toSingleDnpException(throwable);
                        }
                    });
        } else {
            return queryWithDbOnly(db, params.getLeft(), params.getMiddle())
                    .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
        }

    }

    private Single<ReadResult> queryWithDbOnly(TLDatabaseRx db,
                                               com.tracelink.wv.utils.common.model.query.QueryWithScope queryWithScope,
                                               com.tracelink.wv.utils.common.model.context.ReadContext readContext) {

        TLDBPagingInfoMap pagingInfoMap = new TLDBPagingInfoMap(cacheAdapter, defaultLogger);
        return pagingInfoMap.mapInfoFromKey(queryWithScope)
                .flatMap(q -> {
                    return db.query(q, ContextUtils.getChildReadContext(readContext));
                })
                .observeOn(Schedulers.io())
                .map(WorldviewReadResultImpl::new)
                .flatMap(res -> pagingInfoMap.mapInfoToKey(res, queryWithScope))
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
                                                   com.tracelink.wv.utils.common.model.query
                                                           .QueryWithScope queryWithScope,
                                                   com.tracelink.wv.utils.common.model.context.ReadContext readContext,
                                                   List<String> queryScopeStrings) {
        QueryWithScope queryWithScopeAc = queryWithScope;
        if (db instanceof TLDatabaseRxImpl) {
            com.tracelink.wv.utils.common.model.query.Query query = ((TLDatabaseRxImpl) db)
                    .queryWithAc(queryWithScope, readContext)
                    .get();
            // above always returns instance of parent type (Query) when AC is on,
            // despite passing instance of child type (QueryWithScope). See TLNK-33872.
            // So below we create instance of child type and populate it with scopes.
            queryWithScopeAc = new QueryWithScope(query);
            queryWithScopeAc.setIndexScopes(queryWithScope.getIndexScopes());
        }
        QueryCacheRequest queryCacheRequest = new QueryCacheRequest();
        queryCacheRequest.setQuery(queryWithScopeAc.toJson());
        queryCacheRequest.setAttrib(null);

        QueryLoader loader = new TLDBQueryLoader(
                cacheAdapter.getWvCacheConfig(),
                queryWithScopeAc,
                db,
                readContext,
                queryScopeStrings,
                new TLDBPagingInfoMap(cacheAdapter, defaultLogger),
                defaultLogger);

        return cacheAdapter.getQueryWithLoader(queryCacheRequest, loader, defaultLogger);
    }

    private Single<ReadResult> queryWithCacheAndDb(TLDatabaseRx db,
                                                   com.tracelink.wv.utils.common.model.query
                                                           .QueryWithScope queryWithScope,
                                                   com.tracelink.wv.utils.common.model.context
                                                           .ReadContext readContext) {
        TLDBDataLoader loader = this.createDataLoader(db, readContext);

        return Single.just(new ReadResultBlender(readContext, queryWithScope))
                     .map(blender -> {
                         blender.getReadContext().setKeyOnly(true); //want keys satisfying the query
                         //need full primary keys not just OBJECT_ID
                         blender.queryWithScope.setKeyFormat(com.tracelink.wv.utils.common.model.query.Query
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
                     .flatMap(blender -> cacheAdapter.getWithLoader(blender.getRequestedPks(),
                                                                    loader,
                                                                    defaultLogger, readContext)
                             .doOnError(t -> defaultLogger.error("getWithLoader err", t))
                             .flatMap(rr -> {
                                 // use the "keyOnly" readResult so the pagingInfo and facets are retained
                                 return Single.<ReadResult>just(blender.dbReadResult.setDocuments(rr.documents()));
                             }))
                     .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }

    private Single<WriteResult> insertSchemaWithDb(
            TLDatabaseRx db, Pair<List<SchemaRegistryInfo>,
            com.tracelink.wv.utils.common.model.context.WriteContext> params) {
        return db.insertSchema(params.getLeft(), ContextUtils.getChildWriteContext(params.getRight()))
                .map(WorldviewWriteResultImpl::new)
                .map(res -> (WriteResult) res)
                .onErrorResumeNext(TLDBDelegator::toSingleDnpException);
    }


    /**
     * Convert exception into standard DNP exception.
     * @param th original exception
     * @return DnpException
     */
    public static Single toSingleDnpException(Throwable th) {
        DnpException dnpException;
        if (th instanceof DnpException) {
            dnpException = (DnpException) th;
        } else if (th instanceof CacheException) {
            dnpException = cacheExceptionToDnpException((CacheException) th);
        } else if (th instanceof LockAcquisitionException) {
            CacheException ex = new CacheException(
                    CacheException.Code.LOCK_FAILURE, CacheException.Code.LOCK_FAILURE.name(),th);
            dnpException = cacheExceptionToDnpException(ex);
        } else if (th instanceof WvDbException) {
            dnpException = dbExceptionToDnpException((WvDbException) th);
        } else if (th instanceof WvWriteException) {
            dnpException = writeExceptionToDnpException((WvWriteException) th);
        } else if (th instanceof WvReadException) {
            dnpException = readExceptionToDnpException((WvReadException) th);
        } else if (th instanceof WvClientException) {
            dnpException = new InternalServerErrorException("unexpected client error.", th);
        } else if (th instanceof LuceneInternalIndexNameMissingException)  {
            return Single.error(th);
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
                dnpException = new TLDBServerBusyException(code.name(), ex);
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
                dnpException = new ValidationException(ex.getMessage(), ex);
                break;
            case FORBIDDEN:
                dnpException = new ForbiddenException(code.name(), ex);
                break;
            case NOT_UNIQUE:
                dnpException = new NotUniqueException(code.name(), ex);
                break;
            case SCHEMA_VALIDATION_ERROR:
                try {
                    ObjectMapper mapper = com.tracelink.dnp.utils.parser.Json.IMPL.getMapper();
                    JsonNode readTreeNode = mapper.readTree(ex.getMessage());
                    String errMsg = mapper.writeValueAsString(readTreeNode.get("errorInfo").get("errMsg"));
                    String unescapedJson = mapper.readValue(errMsg, String.class);
                    dnpException = new SchemaValidationException(unescapedJson, ex);
                } catch (Exception e) {
                    dnpException = new SchemaValidationException(ex.getMessage(), ex);
                }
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
                dnpException = new TLDBServerBusyException(code.name(), ex);
                break;
            case SERVER_OTHERS:
            case UNKNOWN:
            default:
                dnpException = new InternalServerErrorException(code.name(), ex);
                break;
        }
        return dnpException;
    }

    private static DnpException cacheExceptionToDnpException(CacheException ex) {
        DnpException dnpException;
        CacheException.Code code = ex.getCode() != null ? ex.getCode() : CacheException.Code.UNKNOWN;
        switch (code) {
            case LOADER_READ:
                dnpException = readExceptionToDnpException((WvReadException) ex.getCause());
                break;
            case LOADER_WRITE:
                dnpException = writeExceptionToDnpException((WvWriteException) ex.getCause());
                break;
            case LOCK_FAILURE:
                dnpException = new CacheLockAcquisitionException(code.name(),ex);
                break;
            case SERVER_BUSY:
            case SERVER_UNREACHABLE:
                dnpException = new TLDBServerBusyException(code.name(), ex);
                break;
            case SERVER_OTHERS:
            case LOADER_CLIENT:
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
                dnpException = new ValidationException(ex.getMessage(), ex);
                break;
            case NOT_FOUND_ERROR:
                try {
                    ObjectMapper mapper = com.tracelink.dnp.utils.parser.Json.IMPL.getMapper();
                    JsonNode readTreeNode = mapper.readTree(ex.getMessage());
                    String errMsg = mapper.writeValueAsString(readTreeNode.get("errorInfo").get("errMsg"));
                    String unescapedJson = mapper.readValue(errMsg, String.class);
                    dnpException = new ValidationException(unescapedJson, ex);
                } catch (Exception e) {
                    dnpException = new ValidationException(ex.getMessage(), ex);
                }
                break;
            case FORBIDDEN:
                dnpException = new ForbiddenException(code.name(), ex);
                break;
            case NOT_FOUND:
                dnpException = new NotFoundException(code.name(), ex);
                break;
            case SERVER_BUSY:
                dnpException = new TLDBServerBusyException(code.name(), ex);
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
    public Completable update(SchemasRepo repo,
                              String appName,
                              Map<String, String> newItems,
                              ModuleContext moduleContext) {
        Completable result = Completable.complete();
        // Only update if load is for current app
        if (appName.equalsIgnoreCase(this.appName)) {
            defaultLogger.info("Updating TLDB schema repo {}", newItems.size());
            var schemas = newItems.entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith(TYPES_KEY)
                                    || entry.getKey().startsWith(RELATIONSHIPS_KEY))
                        .map(Map.Entry::getValue)
                        .collect(Collectors.toList());

            defaultLogger.info("Schemas to insert {}", schemas.size());
            if (!schemas.isEmpty()) {
                var infoList = SchemaUtils.toRegistryInfoList(schemas).get();
                result = insertSchema(internalDatabase, infoList, defaultLogger)
                        .doOnSuccess(x -> {
                            defaultLogger.info("Loaded {} schemas to TLDB for app {} in dataspace {}",
                                    schemas.size(), appName, dataspace);
                            for (var schemaRegistryInfo : infoList) {
                                populateLuceneFields(schemaRegistryInfo);
                            }
                        })
                        .doOnError(e -> defaultLogger.error(String.format(
                                "error in loading schema for app %s in dataspace %s.", appName, dataspace), e))
                        .ignoreElement();
            }
        }

        return result;
    }

    @Override
    public Completable remove(SchemasRepo repo, String appName) {
        // TODO implement schema clean up sometime, currently no function on client
        return Completable.complete();
    }

    @FunctionalInterface
    public interface CheckedAsyncFunction<T, U, V> {
        Single<V> accept(T subject, U params);
    }

    @FunctionalInterface
    public interface CheckedAsyncFunctionWithRR<T, U, V, W> {
        Single<V> accept(T subject, U params, W rr);
    }

    private <T, U, V> Single<V> chainAsync(T subject, U params, CheckedAsyncFunction<T, U, V> fx) {
        return fx.accept(subject, params).observeOn(Schedulers.io());
    }

    private <T, U, V, W> Single<V> chainAsync(T subject, U params, W rr, CheckedAsyncFunctionWithRR<T, U, V, W> fx) {
        return fx.accept(subject, params, rr).observeOn(Schedulers.io());
    }

    @FunctionalInterface
    public interface CheckedAsyncFunctionWithMap<T, U, V,X, W> {
        Single<V> accept(T subject, U params, X map, W rr);
    }

    private <T, V, U,X, W> Single<V> chainAsyncWithMap(T subject, U params,X map, W rr,
                                                    CheckedAsyncFunctionWithMap<T, U, V,X, W> fx) {
        return fx.accept(subject, params, map, rr).observeOn(Schedulers.io());
    }

    /**
     * Insert one record into LogicalDB.
     * If the record is already in the DB, an exception will be thrown.
     *
     * @param json        a json represents data to be inserted
     * @param contextPack write request context pack
     * @param primaryKeyContextualOwnerIdMap map of keys and corresponding contextOwnerId
     * @return An observable that displays result of insertion.
     */
    public Single<WriteResult> insertOne(String json, WriteContextPack contextPack,
                                         Map<String, String> primaryKeyContextualOwnerIdMap) {
        com.tracelink.wv.utils.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Triple<String, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params =
                Triple.of(json, primaryKeyContextualOwnerIdMap, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::insertOneWithDb));
    }

    /**
     * Validates the subType field against schema for each {@link PipelineRequestContext} in the {@code contextMap}.
     *
     * @param pipelineRequestContextPack {@link PipelineRequestContextPack} to return after validation
     * @param contextMap                 the {@link Map} of {@link PipelineRequestContext} objects to validate
     * @param contextLogger              the {@link ContextLogger} to use for logging
     * @return a {@link Single} of {@link PipelineRequestContextPack}
     */
    public Single<PipelineRequestContextPack> validateSubTypeField(PipelineRequestContextPack
                                                                           pipelineRequestContextPack,
                                                                   Map<String, List<PipelineRequestContext>> contextMap,
                                                                   ContextLogger contextLogger) {
        // Create an Observable that emits the entries of the contextMap.
        return Observable.fromIterable(contextMap.entrySet())
                .flatMap(entry ->
                        Observable.fromCallable(() -> SubTypeUtils.validateSubTypeFieldAgainstSchema(entry.getValue(),
                                        contextLogger, serverSchemaManager))
                                .subscribeOn(Schedulers.computation())
                )
                .concatMapCompletable(completable -> completable)
                .andThen(Single.just(pipelineRequestContextPack));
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<String, com.tracelink.wv.utils.common.model.context.ReadContext> params = Pair.of(key, readContext);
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

        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<String, com.tracelink.wv.utils.common.model.context.ReadContext> params = Pair.of(key, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getOneWithDb))
                .map(rr -> checkTransactionId(dbTxId, rr));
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<String, com.tracelink.wv.utils.common.model.context.ReadContext> params = Pair.of(key, readContext);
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Triple<String, Set<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);
        Triple<String, Set<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params =
                Triple.of(id,schemaIds , readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getByIdWithDb))
                .map(rr -> checkTransactionId(dbTxId, rr));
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Triple<String, Set<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params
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
     * @param primaryKeyContextualOwnerIdMap primaryKey and their contextualOwnerIds
     * @param idToOperationMap - id to operation map
     * @param readResultEntryCache - records read from db
     * @return An observable that displays the result of saving one record.
     */
    public Single<WriteResult> saveOne(String json, WriteContextPack contextPack,
                                       Map<String, String> primaryKeyContextualOwnerIdMap, Map<String,
            String> idToOperationMap, ReadResultEntryCache readResultEntryCache) {
        com.tracelink.wv.utils.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Triple<String, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params =
                Triple.of(json, primaryKeyContextualOwnerIdMap, writeContext);
        defaultLogger.debug("saveOne received modified json: {}", json);
        if (idToOperationMap != null) {
            defaultLogger.debug("saveOne received idToOperationMap: {}", idToOperationMap);
        }
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsyncWithMap(TLDatabaseRx, params,idToOperationMap,
                        readResultEntryCache, this::saveOneWithDb));
    }

    /**
     * Delete one record from LogicalDB.
     * The record should be in DB.
     * If it does not exist, an exception will be thrown.
     *
     * @param key primary key of the record that will be deleted.
     * @param contextPack write request context pack
     * @param primaryKeyContextualOwnerIdMap primaryKey and their contextualOwnerIds
     * @return An observable that displays result of deletion.
     */
    public Single<DeleteResult> deleteOne(String key, WriteContextPack contextPack,
                                          Map<String, String> primaryKeyContextualOwnerIdMap) {
        com.tracelink.wv.utils.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Triple<String, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params =
                Triple.of(key, primaryKeyContextualOwnerIdMap, writeContext);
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
     * @param primaryKeyContextualOwnerIdMap primaryKey and their contextualOwnerIds
     * @return An observable that displays result of inserting multiple records.
     */
    public Single<WriteResult> insertMany(List<String> jsons, WriteContextPack contextPack,
                                          Map<String, String> primaryKeyContextualOwnerIdMap) {
        com.tracelink.wv.utils.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Triple<List<String>, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params =
                Triple.of(jsons, primaryKeyContextualOwnerIdMap, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::insertManyWithDb));
    }

    private Single<WriteResult> insertSchema(TLDatabaseRx db, List<SchemaRegistryInfo> schemas, ContextLogger logger) {
        Pair<List<SchemaRegistryInfo>, com.tracelink.wv.utils.common.model.context.WriteContext> params =
                Pair.of(schemas,
                        new com.tracelink.wv.utils.common.model.context.WriteContext(logger));
        return insertSchemaWithDb(db, params);
    }

    /**
     * Insert Schemas with worldview api.
     *
     * "Admin" method, not used by users.
     *
     * @param schemaRegistryInfo to be inserted
     * @param logger logger received
     * @return WriteResult from insertSchema
     */
    public Single<WriteResult> insertSchema(List<SchemaRegistryInfo> schemaRegistryInfo, ContextLogger logger) {
        return insertSchema(internalDatabase, schemaRegistryInfo, logger);
    }

    /**
     * Save many records into LogicalDB. The records may or may not be in the DB.
     * If one already exists, the record will be updated.
     * If one does not exist, the record will be created.
     *
     * @param jsons A list of jsons, each json represents one record to insert.
     * @param contextPack write request context pack
     * @param primaryKeyContextualOwnerIdMap primaryKey and their contextualOwnerIds
     * @param readResultEntryCache - records read from db
     * @return An observable that displays result of saving multiple records.
     */
    public Single<WriteResult> saveMany(List<String> jsons, WriteContextPack contextPack,
                                        Map<String, String> primaryKeyContextualOwnerIdMap,
                                        ReadResultEntryCache readResultEntryCache) {
        com.tracelink.wv.utils.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Triple<List<String>, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params =
                Triple.of(jsons, primaryKeyContextualOwnerIdMap, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, readResultEntryCache, this::saveManyWithDb));
    }

    /**
     * Delete many records from LogicalDB. The record should be in DB.
     * If one or many records do not exist, no records will be deleted,
     * and an exception will be thrown.
     *
     * @param keys A list of primary keys of which records will be deleted.
     * @param contextPack write request context pack
     * @param primaryKeyContextualOwnerIdMap primaryKey and their contextualOwnerIds
     * @param maxDeleteLimit maxDeleteSize defined by config map or default
     * @return An observable that displays result of deleting multiple records.
     */
    public Single<DeleteResult> deleteMany(List<String> keys, WriteContextPack contextPack,
                                           Map<String, String> primaryKeyContextualOwnerIdMap, int maxDeleteLimit) {
        com.tracelink.wv.utils.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        Triple<List<String>, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params =
                Triple.of(keys, primaryKeyContextualOwnerIdMap, writeContext);
        long numberOfkeysToDelete = keys.stream().distinct().count();
        if (numberOfkeysToDelete > WARN_DELETE_MANY_LIMIT) {
            writeContext.getLogger().warn("DeleteMany request has > 1000 records, recommended to use lower batchSize,"
                    + " current deleteMany has :{} records in it:{}", numberOfkeysToDelete);
        }
        if (numberOfkeysToDelete > maxDeleteLimit) {
            return toSingleDnpException(new WvReadException(WvReadException.Code.VALIDATION_ERROR,
                    "invalid deleteMany request as number of unique "
                            + "pk's to delete exceeds set limit " + maxDeleteLimit));
        }
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::deleteManyWithDb));
    }

    /**
     * Batch write records into LogicalDB. user can perform create/update/save/delete
     *
     * @param batch A list of jsons, each json represents one record to insert.
     * @param contextPack write request context pack
     * @param primaryKeyContextualOwnerIdMap primaryKey and their contextualOwnerIds
     * @param maxDeleteLimit maxDeleteSize defined by config map or default
     * @param readResultEntryCache - records read from db
     * @return An observable that displays result of saving multiple records.
     */
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContextPack contextPack,
                                               Map<String, String> primaryKeyContextualOwnerIdMap, int maxDeleteLimit,
                                               ReadResultEntryCache readResultEntryCache) {
        com.tracelink.wv.utils.common.model.context.WriteContext writeContext = genInternalWriteContext(contextPack);
        long numberOfkeysToDelete = WriteDataWrapper.getNumberOfDeletes(batch);
        if (numberOfkeysToDelete > WARN_DELETE_MANY_LIMIT) {
            writeContext.getLogger().warn("batchWrite request has > 1000 records to delete, use lower batchSize,"
                    + " current DeleteBatch has :{} records in it:{}", numberOfkeysToDelete);
        }
        if (numberOfkeysToDelete > maxDeleteLimit) {
            return toSingleDnpException(new WvReadException(WvReadException.Code.VALIDATION_ERROR,
                    "invalid batchWrite request as number of "
                            + "unique pk's to delete exceeds set limit "
                            + maxDeleteLimit));
        }
        Triple<WriteBatch, Map<String, String>, com.tracelink.wv.utils.common.model.context.WriteContext> params =
                Triple.of(batch, primaryKeyContextualOwnerIdMap, writeContext);
        return getDbInstance(writeContext.getLogger())
                .flatMap(TLDatabaseRx ->
                        chainAsync(TLDatabaseRx, params, readResultEntryCache, this::batchWriteWithDb));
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<List<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params = Pair.of(keys, readContext);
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);
        Pair<List<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params = Pair.of(keys, readContext);
        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> chainAsync(TLDatabaseRx, params, this::getManyWithDb)).map(rr ->
                        checkTransactionId(dbTxId, rr));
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<List<String>, com.tracelink.wv.utils.common.model.context.ReadContext> params = Pair.of(keys, readContext);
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);

        Pair<Pair<String, Integer>, com.tracelink.wv.utils.common.model.context.ReadContext> params =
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
                                                   long dbTxId, ReadContextPack contextPack) {
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);
        Pair<String, Integer> pair = Pair.of(lastScanKey, pageSize);
        Pair<Pair<String, Integer>, com.tracelink.wv.utils.common.model.context.ReadContext> params =
                Pair.of(pair, readContext);

        return getDbInstance(readContext.getLogger())
                .flatMap(TLDatabaseRx -> scanWithDb(TLDatabaseRx, params))
                .map(rr -> checkTransactionId(dbTxId, rr));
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);

        Pair<Pair<String, Integer>, com.tracelink.wv.utils.common.model.context.ReadContext> params =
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
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.EVENTUAL);
        return sendQuery(query, readContext);
    }

    /**
     * stores luceneIndexList in luceneInternalIndexFieldName
     *
     * @param query the query
     * @param schemas List of SchemaRegistryInfo
     * @param readContextPack read request context pack
     */
    public void populateSubtypeLuceneFields(Query query, List<SchemaRegistryInfo> schemas,
                                            ReadContextPack readContextPack) {
        List<String> schemaIds = schemas.stream()
                .map(schemaRegistryInfo1 -> {
                    defaultLogger.debug("Schemas Id is {}, and version is {} ",
                            schemaRegistryInfo1.getSchemaId(), schemaRegistryInfo1.getSubVersion());
                    return createKey(schemaRegistryInfo1.getSchemaId(), schemaRegistryInfo1.getSubVersion());
                })
                .collect(Collectors.toList());

        String baseSchemaId = getSchemaKeyFromQuery(query);
        var subtypeSchemas = schemaWithSubtype.get(baseSchemaId);
        defaultLogger.debug("SchemaID {} stored subtypes {} subtypeList {} and schemaIds",
                baseSchemaId, subtypeSchemas, schemaIds);

        if (!CollectionUtils.isEmpty(subtypeSchemas) || !subtypeSchemas.containsAll(schemaIds)) {
            var subtypeSchemaList = schemas.stream()
                    .map(schema -> schema.getSchemaId())
                    .collect(Collectors.toSet());
            var schemasList = serverSchemaManager.getAllChildrenSchemasBySolutionId(
                    subtypeSchemaList, readContextPack.getSolutionId());
            schemasList.addAll(schemas.stream()
                    .map(schema -> schema.getSchemaId())
                    .collect(Collectors.toList()));

            var luceneIndexList = new HashSet<String>();
            var subTypeList = new HashSet<String>();
            for (String schema : schemasList) {
                SchemaRegistryInfo schemaRegistryInfo = new SchemaRegistryInfo();
                schemaRegistryInfo.setSchemaId(schema);
                schemaRegistryInfo.setSolutionId(readContextPack.getSolutionId());
                schemaRegistryInfo.setSubVersion(0L);
                Optional<Schema> schemaObj = serverSchemaManager.getSchema(schemaRegistryInfo);
                schemaObj.ifPresent(value -> {
                    var luceneIndexDef = value.getLuceneInternalIndexName2IndexDefMap();
                    var luceneIndex = value.getLuceneInternalIndexNameMap();
                    luceneIndex.forEach((key, value1) -> {
                        IndexDef indexDef = luceneIndexDef.get(value1);
                        List<String> indexDefFields = indexDef.getFields();
                        Set<String> indexList = indexDefFields.stream()
                                .map(fields -> fields.substring(1))
                                .collect(Collectors.toSet());
                        luceneIndexList.addAll(indexList);
                        subTypeList.add(createKey(value.getSchemaId(), value.getSubVersion()));
                    });
                });
            }
            defaultLogger.debug("SchemaID {} with these luceneIndexList is stored {} "
                    + "for the subtypeList {}", baseSchemaId, luceneIndexList, subTypeList);
            luceneInternalIndexFieldName.put(baseSchemaId, luceneIndexList);
            schemaWithSubtype.put(baseSchemaId, subTypeList);
        }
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
        var context = genInternalReadContext(contextPack);
        return sendQuery(query, context)
                .map(rr -> checkTransactionId(dbTxId, rr));
    }

    private Single<Triple<QueryWithScope, com.tracelink.wv.utils.common.model.context.ReadContext , List<String>>>
            getQueryParams(Query query, com.tracelink.wv.utils.common.model.context.ReadContext context,
                           TLDatabaseRx database)
            throws WvReadException {
        var indexDefMap = database.getIndexDef(query);
        List<String> emptyAllowedIndexes = new ArrayList<>();
        if (indexDefMap != null) {
            indexDefMap.forEach((index,def) -> {
                if (def.isEmptyAllowed()) {
                    emptyAllowedIndexes.add(index);
                }
            });
        }
        Query modifiedQuery = getModifiedQuery(query,emptyAllowedIndexes);
        return TLDBQueryConverter.toWorldviewQueryWithScope(modifiedQuery, emptyAllowedIndexes)
                .map(qws -> Pair.of(qws, context))
                .onFailure(ex -> context.getLogger().error("Invalid query: "
                        + Json.encode(modifiedQuery), ex))
                .mapException(e -> new ValidationException("Bad query content.", e))
                .toSingle()
                .flatMap(pr -> database.getScopeIndexesFromQuery(modifiedQuery,
                                WvUtils.QUERY_SCOPE_SCHEMA_ID)
                        .map(ls -> ls.stream()
                                .map(s -> s.replaceAll(":v[0-9]+.json:", ":"))
                                .collect(Collectors.toList()))
                        .flatMap(siq -> Single.just(Triple.of(pr.getLeft(), pr.getRight(), siq))));
    }

    private static ReadResult checkTransactionId(long dbTxId, ReadResult readResult)
            throws BadRequestException {
        if (readResult.getDbTxId() != 0 && readResult.getDbTxId() < dbTxId) {
            throw new BadRequestException("Requested transaction id is not present with the node at this moment."
                    + " requested transaction id: " + dbTxId + ", Available transaction id: " + readResult.getDbTxId());
        }
        return readResult;
    }

    /**
     * Query records from the latest LogicalDB view; the view is created since the time this request is issued.
     *
     * @param query the query
     * @param contextPack read request context pack
     * @return An observable that displays the latest result of querying one or multiple records.
     */
    public Single<ReadResult> queryLatest(Query query, ReadContextPack contextPack) {
        com.tracelink.wv.utils.common.model.context.ReadContext readContext = genInternalReadContext(contextPack);
        readContext.setConsistencyMode(ConsistencyMode.LATEST);
        return sendQuery(query, readContext);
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

    public void recordTimerMetricData(TLDBMetricRegistry.TLDBMetricsEnum metricEnum, Timer.Sample sample) {
        long time = sample.stop(tldbMetricRegistry.getTimer(metricEnum));
        tldbMetricRegistry.getTimer(metricEnum).record(time, TimeUnit.NANOSECONDS);
    }

    public void recordRequestCount(TLDBMetricRegistry.TLDBMetricsEnum metricEnum) {
        tldbMetricRegistry.getCounter(metricEnum).increment();
    }

    /**
     * Sends a query to the database and returns the result.
     *
     * @param query The query to be sent.
     * @param context The context for the read operation.
     * @return A Single containing the result of the query.
     */
    private Single<ReadResult> sendQuery(Query query, com.tracelink.wv.utils.common.model.context.ReadContext context) {
        return getDbInstance(context.getLogger())
                .flatMap(
                        database -> {
                            switch (query.getDocumentDetails()) {
                                case ALL_FIELDS:
                                    context.setKeyOnly(false);
                                    context.setLuceneFieldsOnly(false);
                                    break;
                                case KEY_ONLY:
                                    context.setKeyOnly(true);
                                    context.setLuceneFieldsOnly(false);
                                    break;
                                case LUCENE_FIELDS_ONLY:
                                    context.setKeyOnly(false);
                                    context.setLuceneFieldsOnly(true);
                                    break;
                                case UNSET:
                                default:
                                    break;
                            }
                            if (!ArrayUtils.isEmpty(query.getIncludeFields())) {

                                //To set key only if the includeFields have just id
                                if (query.getIncludeFields().length == 1
                                        && Objects.equals(query.getIncludeFields()[0], "id")) {
                                    context.setKeyOnly(true);
                                    defaultLogger.debug("Key Only is set true");
                                }

                                //If it is a lucene query and include fields have lucene fields set lucenefieldsonly
                                if (isLuceneQuery(query)) {
                                    defaultLogger.debug("It is a lucene query");
                                    if (areAllLuceneFields(query)) {
                                        context.setLuceneFieldsOnly(true);
                                        defaultLogger.debug("Lucene Fields Only set true");
                                    }
                                }
                            }

                            //To have the flags transferred from readContext to Query object.
                            if (context.isLuceneFieldsOnly()) {
                                query.setDocumentDetails(Query.DocumentDetails.LUCENE_FIELDS_ONLY);
                            }
                            //KEY_ONLY takes higher precedence
                            if (context.isKeyOnly()) {
                                query.setDocumentDetails(Query.DocumentDetails.KEY_ONLY);
                            }
                            return getQueryParams(query, context, database)
                                    .flatMap(params -> chainAsync(database, params, this::queryWithDb))
                                    .flatMap(readResult -> handleIncludeFields(readResult, query));
                        });
    }

    private String getSchemaKeyFromQuery(Query query) {
        Try<String> schemaIdTry = SchemaUtils.extractSchemaId(query);
        if (schemaIdTry.isSuccess()) {
            String schemaId = WorldviewDatabaseUtils.toEffectiveSchemaId(schemaIdTry.get());
            Schema schema = null;
            try {
                schema = serverSchemaManager.getSchema(schemaId);
            } catch (Exception e) {
                defaultLogger.error("Error while getting the schemaID {} with error {}", schemaId, e);
            }
            if (schema != null) {
                return createKey(schema.getSchemaId(), Long.valueOf(schema.getSchemaVersion()));
            }
        }
        return "";
    }

    /**
     * This function checks if all the fields in includeFields are lucene fields
     *
     * @param query The query
     * @return true if all the fields in includeFields are lucene fields
     */
    private boolean areAllLuceneFields(Query query) {
        String key = getSchemaKeyFromQuery(query);
        Set<String> luceneFields = luceneInternalIndexFieldName.get(key);
        if (!CollectionUtils.isEmpty(luceneFields)) {
            defaultLogger.debug("lucene fields stored for key {} are {}", key, luceneFields);
            return luceneFields.containsAll(List.of(query.getIncludeFields()));
        } else {
            defaultLogger.warn("No lucene fields found for key {}", key);
            return false;
        }
    }


    /**
     * This function checks if it is lucene query
     *
     * @param query The query
     * @return true if it is a lucene query
     */
    private boolean isLuceneQuery(Query query) {
        List<String> emptyAllowedIndexes = new ArrayList<>();
        return TLDBQueryConverter.toWorldviewQueryWithScope(query, emptyAllowedIndexes)
                .map(query1 -> QueryUtils.getTerms(query1.getPredicates().get(0))
                        .stream().anyMatch(term -> term instanceof FtsTerm)
                ).get();
    }

    /**
     * This function processes the includeFields parameter in a query.
     * It filters the fields to be included based on the provided includeFields parameter.
     * It then updates the original JSON payload with the included fields only.
     *
     * @param readResult The original read result from the database.
     * @param query      The query object containing the includeFields parameter.
     * @return A Single containing the updated read result with the included fields only.
     */

    private Single<ReadResult> handleIncludeFields(ReadResult readResult, Query query) {
        // Retrieve the fields to include from the query
        String[] includedFields = query.getIncludeFields();
        // Check if there are no included fields or if the field is "id"
        if (includedFields == null || includedFields.length == 0
                || (includedFields.length == 1 && includedFields[0].equals("id"))) {
            return Single.just(readResult);
        }

        WorldviewReadResultImpl readResultImpl = new WorldviewReadResultImpl(readResult);
        List<ReadResultEntry> documentEntries = readResult.documents();
        List<ReadResultEntry> processedDocuments = new ArrayList<>();

        // Process each document entry
        documentEntries.forEach(doc -> {
            doc.payload().ifPresent(payload -> {

                JsonObject.fromJson(payload).onSuccess(jsonObject -> {
                    Map<String, Object> originalMap = jsonObject.getMap();
                    Map<String, Object> sourceMap = originalMap;
                    List<String> list = new ArrayList<>();
                    checkIfValidFields(sourceMap, list, "");
                    List<String> indexList = new ArrayList<>();
                    List<String> requiredList = new ArrayList<>();
                    requiredList.addAll(List.of(includedFields));

                    for (int i = 0; i < requiredList.size(); i++) {
                        int finalI = i;
                        if (!list.stream().anyMatch(k -> k.equals(requiredList.get(finalI)))) {
                            indexList.add(requiredList.get(finalI));
                        }
                    }
                    requiredList.removeAll(indexList);
                    Set<String> requiredFields = new HashSet<>(requiredList);
                    Map<String, Object> resultMap = originalMap;
                    WorldviewReadResultEntryImpl worldviewEntry = new WorldviewReadResultEntryImpl(doc);
                    removeNonRequiredElements(resultMap, requiredFields, "");

                    // Set the processed payload in the result entry
                    String jsonString = new JsonObject(originalMap).toString();
                    worldviewEntry.setPayload(jsonString);
                    processedDocuments.add(worldviewEntry);
                }).onFailure(error -> {
                    defaultLogger.debug("Error parsing JSON while processing includeFields {}", error.getMessage());
                });
            });
        });

        readResultImpl.setDocuments(processedDocuments);
        return Single.just(readResultImpl);
    }

    private static void checkIfValidFields(Map<String, Object> sourceMap, List<String> list, String root) {
        Iterator<Map.Entry<String, Object>> iterator = sourceMap.entrySet().iterator();

        while (iterator.hasNext()) {
            Map.Entry<String, Object> entry = iterator.next();
            String fieldName = root + entry.getKey();  // Concatenate the field name with the root path
            Object value = entry.getValue();
            list.add(fieldName);

            // If the value is a Map, recurse into it
            if (value instanceof Map) {
                checkIfValidFields((Map<String, Object>) value, list, fieldName + "/");
            } else if (value instanceof List) {
                List<Object> newList = new ArrayList<>();
                for (Object item : (List<Object>) value) {
                    if (item instanceof Map) {
                        Map<String, Object> itemMap = (Map<String, Object>) item;
                        checkIfValidFields(itemMap, list, fieldName + "/");
                        newList.add(itemMap);
                    } else {
                        newList.add(item);
                    }
                }
                if (!newList.isEmpty()) {
                    sourceMap.put(entry.getKey(), newList);
                }
            }
        }
    }

    private static void removeNonRequiredElements(Map<String, Object> sourceMap, Set<String> requiredFields,
                                                 String root) {
        Iterator<Map.Entry<String, Object>> iterator = sourceMap.entrySet().iterator();

        while (iterator.hasNext()) {
            Map.Entry<String, Object> entry = iterator.next();
            String fieldName = root + entry.getKey();  // Concatenate the field name with the root path
            Object value = entry.getValue();

            // If the value is a Map, recurse into it
            if (value instanceof Map) {
                removeNonRequiredElements((Map<String, Object>) value, requiredFields, fieldName + "/");
            } else if (value instanceof List) {
                List<Object> newList = new ArrayList<>();
                for (Object item : (List<Object>) value) {
                    if (item instanceof Map) {
                        Map<String, Object> itemMap = (Map<String, Object>) item;
                        removeNonRequiredElements(itemMap, requiredFields, fieldName + "/");
                        newList.add(itemMap);
                    } else {
                        newList.add(item);
                    }
                }
                if (!newList.isEmpty()) {
                    sourceMap.put(entry.getKey(), newList);
                }
//                else {
//                    iterator.remove();  // If the list is empty, remove the field
//                }
            }

            // After recursion, check if the field is required, and remove it if not
            if (!isFieldRequired(fieldName, requiredFields)) {
                iterator.remove();
            }
        }
    }

    private static boolean isFieldRequired(String fieldPath, Set<String> requiredFields) {
        return requiredFields.stream().anyMatch(required ->
                required.equals(fieldPath)
                        || required.startsWith(fieldPath + "/")
                        || fieldPath.startsWith(required + "/")
        );
    }

    /**
     * Create a write batch.
     *
     * @return write batch instance
     */
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl(this.defaultLogger);
    }

    private com.tracelink.wv.utils.common.model.context.WriteContext genInternalWriteContext(
            WriteContextPack contextPack) {
        com.tracelink.wv.utils.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.utils.common.model.context.WriteContext(contextPack.getContextLogger());
        writeContext.setUserId(contextPack.getUserId());
        writeContext.setOwnerId(contextPack.getOwnerId());
        writeContext.setContextualOwnerId(contextPack.getContextualOwnerId());
        writeContext.setProcessNetworkId(contextPack.getProcessNetworkId());
        writeContext.setProcessNetworkMemberships(contextPack.getProcessNetworkMemberships());
        writeContext.setRequesterMemberships(contextPack.getRequesterMemberships());
        writeContext.setLinking(contextPack.isLinking());
        writeContext.setLinkingOff(contextPack.getLinkingOff());
        writeContext.setSkipVerChk(contextPack.getWriteContext().isSkipVerChk());
        writeContext.setSkipDerivedFieldWithRelationshipLookup(
                contextPack.getWriteContext().isSkipDerivedFieldWithRelationshipLookup());
        writeContext.setSubTypeMap(contextPack.getSubTypeMap());
        writeContext.setSolutionId(contextPack.getSolutionId());
        writeContext.setTlId(contextPack.getTlId());
        writeContext.setBusinessObject(contextPack.getBusinessObject());
        writeContext.setBaseObjectType(contextPack.getBaseObjectType());
        writeContext.setAgentId(contextPack.getAgentId());
        writeContext.setPartnersByAppMemberships(contextPack.getWriteContext().getPartnersByAppMemberships());
        return writeContext;
    }

    private com.tracelink.wv.utils.common.model.context.ReadContext genInternalReadContext(
            ReadContextPack contextPack) {
        com.tracelink.wv.utils.common.model.context.ReadContext readContext =
                new com.tracelink.wv.utils.common.model.context.ReadContext(contextPack.getContextLogger());
        readContext.setUserId(contextPack.getUserId());
        readContext.setOwnerId(contextPack.getOwnerId());
        readContext.setContextualOwnerId(contextPack.getContextualOwnerId());
        readContext.setProcessNetworkId(contextPack.getProcessNetworkId());
        readContext.setProcessNetworkMemberships(contextPack.getProcessNetworkMemberships());
        readContext.setRequesterMemberships(contextPack.getRequesterMemberships());
        readContext.setLinking(contextPack.isLinking());
        readContext.setLinkingOff(contextPack.getLinkingOff());
        readContext.setKeyOnly(contextPack.getReadContext().isKeyOnly());
        readContext.setLuceneFieldsOnly(contextPack.getReadContext().isLuceneFieldsOnly());
        readContext.setSolutionId(contextPack.getSolutionId());
        readContext.setPartnerNodeIdsForOwner(contextPack.getReadContext().getPartnerNodesForOwner());
        readContext.setBusinessObject(contextPack.getBusinessObject());
        readContext.setBaseObjectType(contextPack.getBaseObjectType());
        readContext.setPartnerNetworkNodeId(contextPack.getPartnerNetworkNodeId());
        readContext.setPartnersByAppMemberships(contextPack.getReadContext().getPartnersByAppMemberships());
        return readContext;
    }

    private com.tracelink.wv.utils.common.model.context.ReadContext genInternalReadContext(
            com.tracelink.wv.utils.common.model.context.WriteContext writeContext) {
        com.tracelink.wv.utils.common.model.context.ReadContext readContext =
                new com.tracelink.wv.utils.common.model.context.ReadContext(writeContext.getLogger());
        if (writeContext.getOwnerId().isPresent()) {
            readContext.setUserId(writeContext.getOwnerId().get());
        }
        if (writeContext.getOwnerId().isPresent()) {
            readContext.setOwnerId(writeContext.getOwnerId().get());
        }
        if (writeContext.getContextualOwnerId().isPresent()) {
            readContext.setContextualOwnerId(writeContext.getContextualOwnerId().get());
        }
        if (writeContext.getProcessNetworkId().isPresent()) {
            readContext.setProcessNetworkId(writeContext.getProcessNetworkId().get());
        }
        if (writeContext.getPartnersByAppMemberships() != null
                && !writeContext.getPartnersByAppMemberships().isEmpty()) {
            readContext.setPartnersByAppMemberships(writeContext.getPartnersByAppMemberships());
        }

        readContext.setProcessNetworkMemberships(writeContext.getProcessNetworkMemberships());
        readContext.setRequesterMemberships(writeContext.getRequesterMemberships());
        readContext.setLinking(writeContext.isLinking());
        readContext.setLinkingOff(writeContext.getLinkingOff());
        readContext.setKeyOnly(false);
        readContext.setLuceneFieldsOnly(false);
        writeContext.getBusinessObject().ifPresent(readContext::setBusinessObject);
        writeContext.getBaseObjectType().ifPresent(readContext::setBaseObjectType);
        if (writeContext.getPartnersByAppMemberships() != null
                && !writeContext.getPartnersByAppMemberships().isEmpty()) {
            readContext.setPartnersByAppMemberships(writeContext.getPartnersByAppMemberships());
        }
        return readContext;
    }

    // method to check if throwable is a CacheException and as a fallback strategy should it fetch records from DB
    private boolean shouldFallbackToTLDB(Throwable throwable) {
        if (throwable instanceof CacheException) {
            return CACHE_FALLBACK_ERRORS.contains(((CacheException) throwable).getCode());
        } else if (throwable.getCause() instanceof  CacheException) {
            return CACHE_FALLBACK_ERRORS.contains(((CacheException) throwable.getCause()).getCode());
        } else {
            return false;
        }
    }

    public static class Builder {
        private String appName;
        private String dbName;
        private String dataspace;
        private Vertx vertx;
        private TLDBClientRxCacheAdapter cacheAdapter;
        private ContextLogger defaultLogger;
        private ModuleContext moduleContext;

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
        private String solutionId;
        private String tlId;
        private Map<Pair<String, String>, Triple<String, Integer, Long>> subTypeMap = new HashMap<>();

        public WriteContext getWriteContext() {
            return writeContext;
        }

        public WriteContextPack setWriteContext(WriteContext writeContext) {
            this.writeContext = writeContext;
            return this;
        }

        public Map<Pair<String, String>, Triple<String, Integer, Long>> getSubTypeMap() {
            return subTypeMap;
        }

        public void setSubTypeMap(Map<Pair<String, String>, Triple<String, Integer, Long>> subTypeMap) {
            this.subTypeMap = subTypeMap;
        }

        public String getSolutionId() {
            return solutionId;
        }

        public WriteContextPack setSolutionId(String solutionId) {
            this.solutionId = solutionId;
            return this;
        }

        public String getTlId() {
            return tlId;
        }

        public WriteContextPack setTlId(String tlId) {
            this.tlId = tlId;
            return this;
        }

        @Override
        protected WriteContextPack toChild() {
            return this;
        }
    }

    public static class ReadContextPack extends ContextPackBase<ReadContextPack> {

        private ReadContext readContext;
        private String solutionId;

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

        public String getSolutionId() {
            return solutionId;
        }

        public ReadContextPack setSolutionId(String solutionId) {
            this.solutionId = solutionId;
            return this;
        }
    }

    abstract static class ContextPackBase<T> {

        protected ContextLogger contextLogger;
        protected String userId;
        protected String ownerId;
        protected String contextualOwnerId;
        protected String processNetworkId;
        protected Set<String> processNetworkMemberships;
        protected Set<String> requesterMemberships;
        protected boolean linking;
        protected Set<String> linkingOff;
        protected String businessObject;
        protected String baseObjectType;
        protected String partnerNetworkNodeId;
        protected String agentId;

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

        public Set<String> getProcessNetworkMemberships() {
            return processNetworkMemberships;
        }

        public T setProcessNetworkMemberships(Set<String> processNetworkMemberships) {
            this.processNetworkMemberships = processNetworkMemberships;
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

        public T setBusinessObject(String businessObject) {
            this.businessObject = businessObject;
            return toChild();
        }

        public T setAgentID(String agentId) {
            this.agentId = agentId;
            return toChild();
        }

        public String getAgentId() {
            return agentId;
        }

        public String getBusinessObject() {
            return businessObject;
        }

        public T setBaseObjectType(String baseObjectType) {
            this.baseObjectType = baseObjectType;
            return toChild();
        }

        public String getBaseObjectType() {
            return baseObjectType;
        }

        public T setPartnerNetworkNodeId(String partnerNetworkNodeId) {
            this.partnerNetworkNodeId = partnerNetworkNodeId;
            return toChild();
        }

        public String getPartnerNetworkNodeId() {
            return partnerNetworkNodeId;
        }
    }

    /**
     * Blends ReadResultEntrys that are found in the cache with ReadResultEntrys found in the TLDB to satisfy a
     * ReadRequest. Note that usage of this is now for Query use-case only.
     */
    static class ReadResultBlender {
        //the full list of requested primary keys as a LinkedHashSet
        LinkedHashSet<String> requestedPksSet;
        //the query object, if request is a query
        com.tracelink.wv.utils.common.model.query.QueryWithScope queryWithScope;
        //the readContext
        com.tracelink.wv.utils.common.model.context.ReadContext readContext;
        //is original request keyOnly
        boolean isOriginalRequestKeyOnly;

        //entries that were found in the database
        List<ReadResultEntry> databaseEntries = new ArrayList<>();

        //the readResult returned from the DB, populated w/ReadResultEntry's that were not found in the cache
        WorldviewReadResultImpl dbReadResult;


        /*
         * Constructs a ReadResultBlender initialized with the ReadContext and the Query
         */
        ReadResultBlender(com.tracelink.wv.utils.common.model.context.ReadContext readContext,
                          com.tracelink.wv.utils.common.model.query.QueryWithScope queryWithScope) {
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

        /**
         * Returns a unique Set of the keys requested in the same order as
         * was requested.
         *
         * @return a Set of the keys sorted as originally requested (LinkedHashSet)
         */
        Set<String> getRequestedPks() {
            return this.requestedPksSet;
        }

        void setRequestedPks(List<String> requestedPks) {
            this.requestedPksSet = new LinkedHashSet<>(requestedPks);
        }

        com.tracelink.wv.utils.common.model.context.ReadContext getReadContext() {
            readContext.setKeyOnly(this.isOriginalRequestKeyOnly);
            return readContext;
        }

        /**
         * Set the ReadResult retrieved from TLDB. This is to contain the ReadResultEntrys that had to be
         * read from the DB because they were not found in the cache.
         *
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
        private ContextLogger logger;

        enum Type { INSERT, SAVE, DELETE, BATCH }

        //the type of write operation being performed
        private final Type type;

        //the data being updated, inserted or deleted
        private List<String> objectsForUpdateAsJson = new ArrayList<>();
        private Set<String> keysForUpdate = new HashSet<>();

        //the batch provided by the caller for processing
        private WriteBatch batchForUpdate;

        //the working batch used to wrap caller updates together with scopeKey updates
        private WriteBatch workingBatch;

        //the result to be returned to the caller
        private WriteResult writeResult;
        private DeleteResult deleteResult;
        private BatchWriteResult batchWriteResult;


        private WriteDataWrapper(Type type, ContextLogger val) {
            this.type = type;
            this.logger = val;
        }

        public static WriteDataWrapper createForKeyList(Type type, List<String> keyList, ContextLogger logger) {
            WriteDataWrapper wdw = new WriteDataWrapper(type, logger);
            return wdw.setKeysForUpdate(new HashSet<>(keyList));
        }

        public static WriteDataWrapper createForObjectList(Type type, List<String> objectsList, ContextLogger logger) {
            WriteDataWrapper wdw = new WriteDataWrapper(type, logger);
            return wdw.setObjectsForUpdate(objectsList);
        }

        public static WriteDataWrapper createForWriteBatch(Type type, WriteBatch writeBatch, ContextLogger logger) {
            WriteDataWrapper wdw = new WriteDataWrapper(type, logger);
            return wdw.setBatchForUpdate(writeBatch);
        }

        private static long getNumberOfDeletes(WriteBatch writeBatch) {
            TLDBWriteBatch tldbWriteBatch = ((WriteBatchImpl) writeBatch).toTLDBWriteBatch();
            return ((TLDBWriteBatchImpl) tldbWriteBatch).getBatch().values()
                    .stream().filter(DataWrapper::isDeleted).count();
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
            this.keysForUpdate = keysForUpdate.stream().map(WorldviewDatabaseUtils::toEffectiveKey)
                    .collect(Collectors.toSet());
            return this;
        }

        public Set<String> getKeysForUpdate() {
            return keysForUpdate;
        }

        /**
         * Sets the writeBatch being processed, and populates the objectsBeingUpdated
         * for create/update. keys being deleted are ignored/skipped in this call since
         * an additional step is needed to fetch the json for those.
         *
         * @param writeBatch the writeBatch
         * @return this instance, after setting the writeBatch
         */
        public WriteDataWrapper setBatchForUpdate(WriteBatch writeBatch) {
            this.batchForUpdate = writeBatch;
            TLDBWriteBatch tldbWriteBatch = ((WriteBatchImpl) writeBatch).toTLDBWriteBatch();
            Map<String, DataWrapper> dataWrapperMap = ((TLDBWriteBatchImpl)tldbWriteBatch).getBatch();
            setObjectsForUpdate(dataWrapperMap.values().stream().filter(dw -> ! dw.isDeleted())
                    .map(DataWrapper::getData).collect(Collectors.toList()));
            return this;
        }

        private WriteDataWrapper setObjectsForUpdate(List<String> objectsForUpdateAsJson) {
            this.objectsForUpdateAsJson = objectsForUpdateAsJson;
            objectsForUpdateAsJson.stream().forEachOrdered(s -> addKeyForUpdate(WvUtils.getEffectiveKey(s)));
            return this;
        }

        private WriteDataWrapper addObjectsForUpdate(List<String> objectsToAdd) {
            this.objectsForUpdateAsJson.addAll(objectsToAdd);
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

        public WriteDataWrapper setWorkingBatch(WriteBatch workingBatch) {
            this.workingBatch = workingBatch;
            return this;
        }
    }

    /**
     * Add workflow states to the data wrapper.
     *
     * @param writeBatch - write batch
     * @param createJsons - list of create json objects
     */
    public void updateCreateJsonsWithWorkflowStates(WriteBatch writeBatch, List<String> createJsons) {
        TLDBWriteBatch tldbWriteBatch = ((WriteBatchImpl) writeBatch).toTLDBWriteBatch();
        Map<String, DataWrapper> dataWrapperMap = ((TLDBWriteBatchImpl)tldbWriteBatch).getBatch();
        createJsons.stream().map(JsonObject::fromJson).filter(Try::isSuccess).map(Try::get).forEach(createObject -> {
            String id = createObject.getString(JsonAttributes.ID);
            String[] schemaIdArray = StringUtils.split(createObject.getString(JsonAttributes.SCHEMA_ID), ":");
            String schema = String.join(":", schemaIdArray[0], schemaIdArray[1]);
            String baseState = createObject.getString(JsonAttributes.WORKFLOW_BASE_STATE);
            String subState = createObject.getString(JsonAttributes.WORKFLOW_SUB_STATE);
            if (dataWrapperMap.get(String.join("#", schema, id)) != null) {
                DataWrapper wrapper = dataWrapperMap.get(String.join("#", schema, id));
                wrapper.setCurrentBaseState(baseState);
                if (!StringUtils.isEmpty(subState)) {
                    wrapper.setCurrentSubState(subState);
                }
            }
        });
    }

    /**
     * Add workflow states to the data wrapper.
     *
     * @param writeBatch - write batch
     * @param updateJsons - list of update json objects
     */
    public void updateUpdateJsonsWithWorkflowStates(WriteBatch writeBatch, List<String> updateJsons) {
        TLDBWriteBatch tldbWriteBatch = ((WriteBatchImpl) writeBatch).toTLDBWriteBatch();
        Map<String, DataWrapper> dataWrapperMap = ((TLDBWriteBatchImpl) tldbWriteBatch).getBatch();
        updateJsons.stream().map(JsonObject::fromJson).filter(Try::isSuccess).map(Try::get).forEach(createObject -> {
            String id = createObject.getString(JsonAttributes.ID);
            String[] schemaIdArray = StringUtils.split(createObject.getString(JsonAttributes.SCHEMA_ID), ":");
            String schema = String.join(":", schemaIdArray[0], schemaIdArray[1]);
            String baseState = createObject.getString(JsonAttributes.WORKFLOW_BASE_STATE);
            String subState = createObject.getString(JsonAttributes.WORKFLOW_SUB_STATE);
            if (dataWrapperMap.get(String.join("#", schema, id)) != null) {
                DataWrapper wrapper = dataWrapperMap.get(String.join("#", schema, id));
                wrapper.setCurrentBaseState(baseState);
                if (StringUtils.isEmpty(subState)) {
                    wrapper.setCurrentSubState(null);
                } else {
                    wrapper.setCurrentSubState(subState);
                }
            }
        });
    }

    public TLDatabaseRx getInternalDatabase() {
        return internalDatabase;
    }
}

