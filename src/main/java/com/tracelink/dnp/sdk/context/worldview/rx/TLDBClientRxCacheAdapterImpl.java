package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET_HIT;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET_MISS;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_PUT;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_PUT_ERROR;

/**
 * Adapts the memcachedClientRx to the TLDBDelegator, simplifying calls between the TLDBDelegator and the
 * MemcachedClient.
 */
public class TLDBClientRxCacheAdapterImpl implements TLDBClientRxCacheAdapter {
    private ContextLogger logger;
    private Boolean cacheEnabled = Boolean.FALSE;
    private MemcachedClientRx memcachedClient;
    private TLDBCacheMetricRegistry metricRegistry;
    private TLDBDataCacheConfig tldbDataCacheConfig;

    private TLDBClientRxCacheAdapterImpl(Builder builder) {
        logger = builder.logger;
        cacheEnabled = builder.cacheEnabled;
        memcachedClient = builder.memcachedClient;
        metricRegistry = builder.metricRegistry;
        logger = builder.logger;
        tldbDataCacheConfig = builder.tldbDataCacheConfig;
        logger.debug("Main Cache Switch enabled: {}",cacheEnabled);
        logger.debug("TLDB Data Cache enabled: {}",tldbDataCacheConfig.isEnableTLDBDataCache());
        logger.debug("TLDB Data Cache TTL: {}",tldbDataCacheConfig.getTldbDataCacheTTL());
        logger.debug("Data Cache test-mode enabled: {}",tldbDataCacheConfig.isCacheTestMode());
    }

    private boolean isDataCacheEnabled() {
        return cacheEnabled && tldbDataCacheConfig.isEnableTLDBDataCache();
    }

    /**
     * Reads the requested records from the cache deserializing each and returning
     * as of Maybe List&lt;WorldviewReadResultEntryImpl&gt;.
     * Returns Maybe.empty() if no records are found in the cache.
     * Returns Maybe.error if an exception is thrown.
     *
     * @param ids a Set of effective primary keys to fetch from the cache.
     * @return a Maybe containing the deserialized items found in the Cache
     */
    @Override
    public Maybe<List<WorldviewReadResultEntryImpl>> getFromCache(Set<String> ids) {
        if (!isDataCacheEnabled()) {
            return Maybe.empty();
        }
        return memcachedClient.get(ids)
        .toMaybe()
        .onErrorResumeNext(t -> {
            if (t instanceof com.tracelink.dnp.api.exceptions.NotFoundException) {
                return Maybe.empty();
            } else {
                return Maybe.error(t);
            }
        })
        .map(Map::values)
        .toObservable()
        .flatMapIterable(item -> item)
        .map(this::toReadResultEntry)
        .toList()
        .map(l -> {
            metricIncrement(CACHE_GET,ids.size());
            return l;
        })
        .map(l -> {
            metricIncrement(CACHE_GET_HIT,l.size());
            return l;
        })
        .map(l -> {
            metricIncrement(CACHE_GET_MISS,ids.size() - l.size());
            return l;
        })
        .filter(l -> l.size() > 0)
        .switchIfEmpty(Maybe.empty());
    }

    /**
     * If cacheEnabled && readResult has at least 1 document, this method extracts the ReadResultEntrys from
     * the supplied readResult, serializes, and puts them into the cache. The primaryKey is the key to the cache.
     *
     * @param readResult the readResult containing the ReadResultEntrys you want to put into the cache
     * @return the supplied readResult
     */
    @Override
    public Single<WorldviewReadResultImpl> putToCache(WorldviewReadResultImpl readResult) {
        if (!isDataCacheEnabled() || readResult.documents() == null || readResult.documents().size() == 0) {
            return Single.just(readResult);
        }

        return Single.just(readResult)
            .toObservable()
            .flatMapIterable(WorldviewReadResultImpl::documents)
            .map(i -> (WorldviewReadResultEntryImpl) i)
            .flatMapMaybe(this::putToCache)
            .map(l -> {
                metricIncrement(CACHE_PUT,1);
                return l;
            })
            .toList()
            .map(l -> readResult);
    }

    /*
     * Returns a Maybe<boolean> that, when subscribed to, will try to write the WorldviewReadResultEntryImpl into the
     * cache. If the call raises an exception, increment the error metric.
     */
    private Maybe<Boolean> putToCache(WorldviewReadResultEntryImpl worldviewReadResultEntry) {
        return memcachedClient.set(worldviewReadResultEntry.primaryKey().get(), Json.encode(worldviewReadResultEntry))
            .toMaybe()
            .doOnError(t -> metricIncrement(CACHE_PUT_ERROR,1))
            .onErrorResumeNext(Maybe.empty());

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
        String jsonToDeserialize = json;
        if (tldbDataCacheConfig.isCacheTestMode()) {
            jsonToDeserialize = flagAsCacheData(json);
        }
        return Json.decodeValue(jsonToDeserialize, WorldviewReadResultEntryImpl.class);
    }

    /*
     * adds marker identifying json sourced from cache
     * Currently, changes first digit in lastUpdatedDateTime from a 1, to a 2.
     * TODO: find better approach for this.
     */
    private String flagAsCacheData(String json) {
        return json.replaceFirst("lastUpdatedDateTime[\\\\][\"][:]1","lastUpdatedDateTime\\\\\":2");
    }

    public static class Builder {
        private MemcachedClientRx memcachedClient;
        private boolean cacheEnabled;
        private ContextLogger logger;
        private TLDBCacheMetricRegistry metricRegistry;
        private TLDBDataCacheConfig tldbDataCacheConfig;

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

        public TLDBClientRxCacheAdapterImpl.Builder withTldbDataCacheConfig(TLDBDataCacheConfig val) {
            tldbDataCacheConfig = val;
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

        public TLDBClientRxCacheAdapter build() {
            return new TLDBClientRxCacheAdapterImpl(this);
        }
    }
}
