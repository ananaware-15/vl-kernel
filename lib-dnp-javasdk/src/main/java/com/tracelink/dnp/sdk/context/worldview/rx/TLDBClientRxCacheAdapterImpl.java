package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.ModuleHealthCheckConfig;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.model.misc.PagingInfoWrapper;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_ERROR;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_HIT;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBPagingInfoMap.PAGING_INFO_KEY_PREFIX;
import static com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader.MAX_CACHE_PAGE_AGE;
import static com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader.MAX_CACHE_PAGE_AGE_NO_QC;

/**
 * Adapts the memcachedClientRx to the TLDBDelegator, simplifying calls between the TLDBDelegator and the
 * MemcachedClient.
 */
public class TLDBClientRxCacheAdapterImpl implements TLDBClientRxCacheAdapter {
    private ContextLogger logger;
    private Boolean cacheEnabled = Boolean.FALSE;
    private MemcachedClientRx memcachedClient;
    private TLDBCacheMetricRegistry metricRegistry;
    private WvCacheConfig wvCacheConfig;
    private CacheInvalidator cacheInvalidator;

    private TLDBClientRxCacheAdapterImpl(Builder builder) {
        logger = builder.logger;
        cacheEnabled = builder.cacheEnabled;
        memcachedClient = builder.memcachedClient;
        metricRegistry = builder.metricRegistry;
        logger = builder.logger;
        wvCacheConfig = builder.wvCacheConfig;
        cacheInvalidator = builder.cacheInvalidator;
    }

    @Override
    public WvCacheConfig getWvCacheConfig() {
        return wvCacheConfig;
    }

    @Override
    public boolean isDataCacheEnabled() {
        return cacheEnabled && wvCacheConfig.isEnableTLDBDataCache();
    }

    @Override
    public boolean isQueryCacheEnabled() {
        return cacheEnabled && wvCacheConfig.isEnableTLDBQueryCache();
    }

    @Override
    public Single<ReadResult> getWithLoader(String id,
                                            TLDBDataLoader loader,
                                            ContextLogger logger,
                                            ReadContext readContext) {
        return getWithLoader(Set.of(id), loader, logger, readContext);
    }

    @Override
    public Single<ReadResult> getWithLoader(Set<String> ids,
                                            TLDBDataLoader loader,
                                            ContextLogger logger,
                                            ReadContext readContext) {
        return ((MemcachedClientRxImpl) memcachedClient)
                .getWithLoader(ids, loader, logger, prepareRequestAccessControlBuilder(logger, readContext))
                .flatMap(rmap -> {
                    List<ReadResultEntry> docList = new ArrayList<>();
                    ReadResult rr = loader.getReadResult() != null ? loader.getReadResult() : newReadResult();
                    //ensure docs are added to result list in same order as requested
                    ids.stream().filter(rmap::containsKey)
                            .map(k -> this.toReadResultEntry(rmap.get(k)))
                            .forEachOrdered(docList::add);
                    rr.documents().clear();
                    rr.documents().addAll(docList);
                    return Single.just(rr);
                });
    }

    @Override
    public Single<ReadResult> getQueryWithLoader(QueryCacheRequest queryCacheRequest,
                                                 QueryLoader loader,
                                                 ContextLogger logger) {
        return ((MemcachedClientRxImpl) memcachedClient).getQueryWithLoader(queryCacheRequest, loader, logger)
                .map(qcr -> qcr.getResult())
                .flatMap(qcrs -> Single.just(toReadResult(qcrs)
                        .setDbTxId(loader.getLastRetrievedDbTxId())));
    }

    /*
     * When all records are found in the cache, we need to create a ReadResult impl
     * to hold the ReadResultEntrys.
     */
    private static WorldviewReadResultImpl newReadResult() {
        return new WorldviewReadResultImpl();
    }

    private void metricIncrement(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum metric, Integer incrementBy) {
        try {
            metricRegistry.getCounter(metric).increment(incrementBy);
            logger.debug("{}s: {}", metric.name(), metricRegistry.getCounter(metric).count());
        } catch (Exception e) {
            logger.error("error incrementing metric {} by {}", metric.name(), incrementBy);
        }
    }

    /*
     * converts a json string to the corresponding WorldviewReadResultEntryImpl
     */
    private WorldviewReadResultEntryImpl toReadResultEntry(String json) {
        return Json.decodeValueRelaxed(json, WorldviewReadResultEntryImpl.class).orElseThrow(RuntimeException::new);
    }

    /*
     * converts a json string to the corresponding WorldviewReadResultImpl
     */
    private WorldviewReadResultImpl toReadResult(String json) {
        return Json.decodeValueRelaxed(json, WorldviewReadResultImpl.class).orElseThrow(RuntimeException::new);
    }


    /**
     * {@inheritDoc}
     */
    public Observable<CacheInvalidator.Result> invalidateByKeys(List<String> effectiveKeys) {
        if (CollectionUtils.isEmpty(effectiveKeys)) {
            return Observable.just(CacheInvalidator.Result.EMPTY);
        }

        return cacheInvalidator.invalidateMany(memcachedClient, effectiveKeys)
                .map(result -> {
                    metricIncrement(result.getSuccess() ? CACHE_DELETE_HIT : CACHE_DELETE_ERROR, 1);
                    return result;
                });
    }

    /**
     * {@inheritDoc}
     */
    public Single<CacheInvalidator.Result> invalidateByKey(String effectiveKey) {
        if (StringUtils.isEmpty(effectiveKey)) {
            return Single.just(CacheInvalidator.Result.EMPTY);
        }
        return cacheInvalidator.invalidateOne(memcachedClient, effectiveKey);
    }

    private RequestAccessControl.Builder prepareRequestAccessControlBuilder(
            ContextLogger contextLogger, ReadContext readContext) {

        String ownerId = readContext.getOwnerId()
                .map(id -> {
                    contextLogger.debug("AccessControl: requestAC-read: ownerId: {}", id);
                    return id;
                })
                .orElse((String) null);
        String processNetworkId = readContext.getProcessNetworkId()
                .map(id -> {
                    contextLogger.debug("AccessControl: requestAC-read: processNetworkId: {}", id);
                    return id;
                })
                .orElse((String) null);
        Set<String> processNetworkMemberships = readContext.getProcessNetworkMemberships();
        boolean isLinking = readContext.isLinking();
        Set<String> linkingOff = readContext.getLinkingOff();
        Set<String> requesterMembership = readContext.getRequesterMemberships();
        Set<String> pnIds = null;
        if (!readContext.getPartnerNodeIdsForOwner().isEmpty()) {
            pnIds = new HashSet<>(readContext.getPartnerNodeIdsForOwner());
        }
        contextLogger.debug("AccessControl: requestAC-read: processNetworkMemberships: {}, isLinking: {}, "
                        + "linkingOff: {}, requesterMembership: {}",
                processNetworkMemberships, isLinking, linkingOff, requesterMembership);
        RequestAccessControl.Builder builder =  RequestAccessControl.builder(ownerId, isLinking, linkingOff, false)
                .withAppMembershipNetworkNodeIds(requesterMembership)
                .withProcessNetworkInfo(processNetworkId, readContext.getProcessNetworkMemberships())
                .withProcessTeamMemberships(pnIds);
        readContext.getBusinessObject().ifPresent(builder::withBusinessObject);
        readContext.getBaseObjectType().ifPresent(builder::withBaseObjectType);
        return builder;
    }

    /**
     * {@inheritDoc}
     */
    public Maybe<PagingInfoWrapper> getPagingInfo(String pagingInfoKey) {
        return memcachedClient.get(pagingInfoKey).map(obj ->
                (PagingInfoWrapper) Json.decodeValueRelaxed(obj, PagingInfoWrapper.class)
                        .orElseThrow(RuntimeException::new));
    }

    /**
     * {@inheritDoc}
     */
    public Single<String> addPagingInfo(PagingInfoWrapper pagingInfo, int ttl) {
        String pagingInfoKey = PAGING_INFO_KEY_PREFIX + Guid.type1();
        String pagingInfoStr = Json.encode(pagingInfo).orElseThrow(RuntimeException::new);
        logger.debug(
                "TLDBClientRxCacheAdapterImpl#mapPagingInfoToKey pagingInfo set key '{}' value '{}' ttl '{}'",
                pagingInfoKey, pagingInfoStr, ttl);

        return memcachedClient.set(pagingInfoKey, ttl, pagingInfoStr)
                .onErrorResumeNext(throwable -> {
                    logger.warn("Failed to add to memcached query pagingInfo " + pagingInfoKey, throwable);
                    // Recover by still returning the key
                    return Single.just(false);
                })
                .map(ignored -> pagingInfoKey);
    }

    public static class Builder {
        private MemcachedClientRx memcachedClient;
        private boolean cacheEnabled;
        private ContextLogger logger;
        private TLDBCacheMetricRegistry metricRegistry;
        private WvCacheConfig wvCacheConfig;
        private CacheInvalidator cacheInvalidator;

        public Builder() {
        }

        public static TLDBClientRxCacheAdapterImpl.Builder newInstance() {
            return new Builder();
        }

        public TLDBClientRxCacheAdapterImpl.Builder withMemcachedClient(MemcachedClientRx val) {
            memcachedClient = val;
            return this;
        }

        public TLDBClientRxCacheAdapterImpl.Builder withWvCachingEnabled(Boolean val) {
            cacheEnabled = val;
            return this;
        }

        public TLDBClientRxCacheAdapterImpl.Builder withWvCacheConfig(WvCacheConfig val) {
            wvCacheConfig = val;
            return this;
        }

        public TLDBClientRxCacheAdapterImpl.Builder withLogger(ContextLogger val) {
            logger = val;
            return this;
        }

        public TLDBClientRxCacheAdapterImpl.Builder withMetricRegistry(TLDBCacheMetricRegistry val) {
            metricRegistry = val;
            return this;
        }

        public TLDBClientRxCacheAdapterImpl.Builder withCacheInvalidator(CacheInvalidator val) {
            cacheInvalidator = val;
            return this;
        }

        public TLDBClientRxCacheAdapter build() {
            return new TLDBClientRxCacheAdapterImpl(this);
        }
    }
}
