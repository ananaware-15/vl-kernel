package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.PagingInfoDetails;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBPagingInfoMap;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.model.query.Query;
import com.tracelink.wv.utils.common.model.query.QueryWithScope;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wvcache.rx.querycache.CacheReadMetadata;
import com.tracelink.wvcache.rx.querycache.QueryCacheConfig;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryCacheResult;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import com.tracelink.wvcache.rx.querycache.QueryScopeField;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class TLDBQueryLoader implements QueryLoader {

    //max age of a cache entry with a page token before we call it stale.
    //since tldb page tokens expire in 30 mins, and we don't want to return a cached page token that is no longer
    //valid, we expire the cache entry if it has a page token "a little less" than 30 mins old.
    public static final int MAX_CACHE_PAGE_AGE = 21 * 24 * 60 * 60; // 21 days
    public static final int MAX_CACHE_PAGE_AGE_NO_QC = 60 * 60;
    private static final long MAX_ALLOWED_THRESHOLD_DIFF = 100000L;
    private long lastRetrievedDbTxId;
    private QueryCacheConfig queryCacheConfig;
    private QueryWithScope queryWithScope;
    private TLDatabaseRx db;
    private ReadContext readContext;
    private List<String> queryScopeStrings;
    private TLDBPagingInfoMap pagingInfoMap;
    private ContextLogger logger;
    private TLDBMetricRegistry tldbMetricRegistry;


    /**
     * Constructor
     * @param queryCacheConfig Custom config for the query cache
     * @param queryWithScope the query being executed
     * @param db the db from which to load data
     * @param readContext the readContext to use when loading data
     * @param queryScopeStrings the set of queryScopeStrings that are used to evaluate invalidation rules
     * @param pagingInfoMap utility to map from paging info key to value
     * @param logger the logger
     */
    public TLDBQueryLoader(QueryCacheConfig queryCacheConfig,
                           QueryWithScope queryWithScope,
                           TLDatabaseRx db,
                           ReadContext readContext,
                           List<String> queryScopeStrings,
                           TLDBPagingInfoMap pagingInfoMap,
                           ContextLogger logger) {
        this.queryCacheConfig = queryCacheConfig;
        this.queryWithScope = queryWithScope;
        this.db = db;
        this.readContext = readContext;
        this.queryScopeStrings = queryScopeStrings;
        this.pagingInfoMap = pagingInfoMap;
        this.logger = logger;
        this.tldbMetricRegistry = new TLDBMetricRegistry(TLDBQueryLoader.class, ModuleContext.builder().build());
    }

    @Override
    public QueryCacheConfig getQueryCacheConfig() {
        return queryCacheConfig;
    }

    @Override
    public Single<QueryCacheResult> load(QueryCacheRequest queryRequest) {
        logger.debug("QueryLoader: load data from db: start");
        return pagingInfoMap.mapInfoFromKey(Query.fromJson(queryRequest.getQuery()))
                .flatMap(query -> {
                    return db.query(query, readContext)
                            .map(WorldviewReadResultImpl::new)
                            .flatMap(res -> pagingInfoMap.mapInfoToKey(res, new QueryWithScope(query)))
                            .map(rr -> {
                                logger.debug("QueryLoader fetched {} from db", rr.documents().size());
                                return rr;
                            })
                            //include the txId and queryScopeStrings in the QueryCacheResult
                            //so they get saved to the cache too
                            .map(rr -> {
                                List<QueryScopeField> scopeFields =
                                        queryScopeStrings.stream()
                                                .map(s -> new QueryScopeField(s, rr.getDbTxId()))
                                                .collect(Collectors.toList());
                                if (lastRetrievedDbTxId < rr.getDbTxId()) {
                                    lastRetrievedDbTxId = rr.getDbTxId();
                                }
                                logger.debug("QueryLoader: load data from db: end");
                                return new QueryCacheResult(Json.encode(rr), scopeFields, rr.pagingInfo());
                            });
                });
    }

    @Override
    public Single<List<QueryScopeField>> load() {
        return Single.just(queryScopeStrings.stream()
                .map(s -> new QueryScopeField(s, 0))
                .collect(Collectors.toList()))
                .flatMap(qsfs -> {
                    logger.debug("getMany: loading scope keys from db: start");
                    return db.getMany(queryScopeStrings, readContext)
                            .map(rr -> {
                                WorldviewReadResultImpl result = new WorldviewReadResultImpl(rr);
                                lastRetrievedDbTxId = result.getDbTxId();
                                return result;
                            })
                            .flatMap(wri -> Single.just(Pair.of(qsfs, wri)));
                })
                .flatMap(pr -> Single.fromCallable(() -> {
                    List<QueryScopeField> scopes = pr.getLeft();
                    Map<String, Long> scopeValues = SchemaUtils.getTransactionId(pr.getRight());
                    scopes.forEach(qsf -> qsf.setTxSeq(scopeValues.getOrDefault(qsf.getScopeIdentifier(),
                            0L)));
                    logger.debug("getMany: found {} scope keys w/ {} persisted txSeq vals: end",
                            scopes.size(), scopeValues.entrySet().size());
                    return scopes;
                }));
    }

    private boolean isCachedPageTokenExpired(String pagingInfo, long creationTime) {
        if (StringUtils.isEmpty(pagingInfo) || pagingInfo.equals("null")) {
            return false;
        }
        Try<PagingInfoDetails> pagingInfoDetails = PagingInfoDetails.getFromString(pagingInfo);
        if (pagingInfoDetails.isFailure()) {
            String errMsg = "TLDBQueryLoader#isCachedPageTokenExpired Fail to convert String to PagingInfoDetails"
                    + ", bad string: " + pagingInfo;
            logger.error(errMsg);
            return true;
        }
        if (pagingInfoDetails.get().getPageIndex() != 0 && pagingInfoDetails.get().getPagingInfoKey() == null) {
            return false;
        }
        boolean isPagingInfoKeyAbsent = pagingInfoMap.getCacheAdapter()
                .getPagingInfo(pagingInfoDetails.get().getPagingInfoKey())
                .isEmpty()
                .blockingGet();
        return isPagingInfoKeyAbsent || isPageTokenExpired(pagingInfo, creationTime);
    }

    private boolean isPageTokenExpired(String pageToken, long creationTime) {
        if (StringUtils.isEmpty(pageToken)) {
            return false;
        }
        long pageTokenAgeSecs = ((System.currentTimeMillis() / 1000L) - creationTime);
        if (pageTokenAgeSecs > MAX_CACHE_PAGE_AGE - 30 * 60) { // 21 days - 30 mins
            logger.debug("old page token: age {} mins",pageTokenAgeSecs / 60);
            return true;
        }
        return false;
    }

    @Override
    public Single<Boolean> isFresh(CacheReadMetadata readMetadata) {
        logger.debug("QueryLoader: entry freshness: start");
        boolean requestPageTokenExpired = false;
        boolean cachedPageTokenExpired = false;
        boolean scopesExpired = false;

        requestPageTokenExpired = isPageTokenExpired(queryWithScope.getPagingInfo(), readMetadata.getCreationTime());
        cachedPageTokenExpired = isCachedPageTokenExpired(readMetadata.getPagingInfo(), readMetadata.getCreationTime());
        scopesExpired = isScopesExpired(readMetadata);

        boolean isFresh = !requestPageTokenExpired && !cachedPageTokenExpired && !scopesExpired;

        logger.debug("QueryLoader: entry freshness={}: end", isFresh);

        return Single.just(isFresh);
    }


    private boolean isScopesExpired(CacheReadMetadata readMetadata) {
        List<QueryScopeField> cachedQueryScopes = Try.ofNullable(readMetadata.getCachedQueryScopes())
                .orElse(List.of());
        List<QueryScopeField> currentQueryScopes = Try.ofNullable(readMetadata.getCurrentQueryScopes())
                .orElse(List.of());

        if (currentQueryScopes.isEmpty()) {
            logger.warn("currentQueryScopes can not be empty to be fetched value from cache");
            Counter counter = tldbMetricRegistry
                    .getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_STALE_CACHE_EMPTY_DB_QUERY_SCOPE);
            counter.increment();
            return true;
        }

        Map<String, Long> cachedScopeValues =
                cachedQueryScopes.stream().collect(Collectors.toMap(QueryScopeField::getScopeIdentifier,
                        QueryScopeField::getTxSeq));
        Map<String, Long> dbScopeValues =
                currentQueryScopes.stream().collect(Collectors.toMap(QueryScopeField::getScopeIdentifier,
                        QueryScopeField::getTxSeq));

        //each cached scope txId should be LTE the scope txId found in the db
        //Note: we can have cached scopes that are not in the DB (no updates have happened yet),
        //      but we should not have scopes in DB that are not in the cache (means entry is stale)
        for (Map.Entry<String, Long> entry : cachedScopeValues.entrySet()) {
            logger.debug("cached scope: {}:{} vs db scope {}:{}", entry.getKey(), entry.getValue(),
                    entry.getKey(), dbScopeValues.getOrDefault(entry.getKey(), 0L));
            Long dbScopeTxSeq = dbScopeValues.getOrDefault(entry.getKey(), 0L);
            Long caScopeTxSeq = entry.getValue();

            //  If txId in db scope is zero, call to the DB
            if (dbScopeTxSeq == 0) {
                logger.warn("db scope scope txId can not be zero");
                Counter counter = tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum
                        .TOTAL_STALE_CACHE_DB_QUERY_SCOPE_TXID_ZERO);

                counter.increment();
                return true;
            }

            //  If txId in cache scope is zero, call to the DB
            if (caScopeTxSeq == 0) {
                logger.warn("cached scope txId can not be zero");
                Counter counter = tldbMetricRegistry.getCounter(TLDBMetricRegistry
                        .TLDBMetricsEnum.TOTAL_STALE_CACHE_CACHE_QUERY_SCOPE_TXID_ZERO);
                counter.increment();
                return true;
            }
            if (dbScopeTxSeq > caScopeTxSeq) {
                return true;
            }

            //  To check if the PVC is deleted and the value in the cache was populated
            //      prior to the delete of PVC. MAX_ALLOWED_THRESHOLD_DIFF is defined in case of HA
            //      where the follower node's dbScopeTxSeq can be smaller than caScopeTxSeq but it can not
            //      be very small compared to caScopeTxSeq.
            if (caScopeTxSeq - dbScopeTxSeq > MAX_ALLOWED_THRESHOLD_DIFF) {
                logger.warn("difference between cached scope txId {} and dbScopeTxId {} is greater than threshold {}",
                        caScopeTxSeq, dbScopeTxSeq, MAX_ALLOWED_THRESHOLD_DIFF);
                Counter counter = tldbMetricRegistry.getCounter(TLDBMetricRegistry
                        .TLDBMetricsEnum.TOTAL_STALE_CACHE_QUERY_SCOPES_DIFF_GREATER_THAN_THRESHOLD);

                counter.increment();
                return true;
            }
        }
        //check for scopes in DB that were not saved with the cached object.
        Collection<String> missedScopes = CollectionUtils.subtract(dbScopeValues.keySet(), cachedScopeValues.keySet());
        if (! missedScopes.isEmpty()) {
            logger.debug("db scopes found that are not in the cached object: {}",
                    String.join(", ",missedScopes));
            return true;
        }
        return false;
    }

    @Override
    public long getLastRetrievedDbTxId() {
        return this.lastRetrievedDbTxId;
    }
}
