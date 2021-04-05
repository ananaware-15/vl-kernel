package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.common.util.schema.SchemaUtils;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_ERROR;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_HIT;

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
                                            ContextLogger logger) {
        return getWithLoader(Set.of(id), loader, logger);
    }

    @Override
    public Single<ReadResult> getWithLoader(Set<String> ids,
                                            TLDBDataLoader loader,
                                            ContextLogger logger) {
        return ((MemcachedClientRxImpl) memcachedClient)
                .getWithLoader(ids, loader, logger)
                .map(rmap -> rmap.values().stream().map(this::toReadResultEntry).collect(Collectors.toList()))
                .flatMap(list -> {
                    ReadResult rr = loader.getReadResult() != null ? loader.getReadResult() : newReadResult();
                    rr.documents().clear();
                    rr.documents().addAll(list);
                    return Single.just(rr);
                });
    }

    @Override
    public Single<ReadResult> getQueryWithLoader(QueryCacheRequest queryCacheRequest,
                                                 QueryLoader loader,
                                                 ContextLogger logger) {
        return ((MemcachedClientRxImpl) memcachedClient).getQueryWithLoader(queryCacheRequest, loader, logger)
                                                        .map(qcr -> qcr.getResult())
                                                        .flatMap(qcrs -> Single.just(toReadResult(qcrs)));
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
            metricRegistry.getCounter(metric).get().increment(incrementBy);
            logger.debug("{}s: {}",metric.name(),metricRegistry.getCounter(metric).get().count());
        } catch (Exception e) {
            logger.error("error incrementing metric {} by {}",metric.name(),incrementBy);
        }
    }

    /*
     * converts a json string to the corresponding WorldviewReadResultEntryImpl
     */
    private WorldviewReadResultEntryImpl toReadResultEntry(String json) {
        return Json.decodeValue(json, WorldviewReadResultEntryImpl.class);
    }

    /*
     * converts a json string to the corresponding WorldviewReadResultImpl
     */
    private WorldviewReadResultImpl toReadResult(String json) {
        return Json.decodeValue(json, WorldviewReadResultImpl.class);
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
                                   metricIncrement(result.getSuccess() ? CACHE_DELETE_HIT : CACHE_DELETE_ERROR,1);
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

    public static class Builder {
        private MemcachedClientRx memcachedClient;
        private boolean cacheEnabled;
        private ContextLogger logger;
        private TLDBCacheMetricRegistry metricRegistry;
        private WvCacheConfig wvCacheConfig;
        private CacheInvalidator cacheInvalidator;

        public Builder() {}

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
