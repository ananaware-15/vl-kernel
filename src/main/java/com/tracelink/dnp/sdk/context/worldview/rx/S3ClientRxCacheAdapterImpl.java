package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import org.apache.commons.lang.StringUtils;

import java.util.Set;

public class S3ClientRxCacheAdapterImpl implements S3ClientRxCacheAdapter {
    private MemcachedClientRx memcachedClient;
    private Boolean cacheEnabled = Boolean.FALSE;
    private ContextLogger logger;
    private TLDBCacheMetricRegistry metricRegistry;
    private WvCacheConfig wvCacheConfig;
    private CacheInvalidator cacheInvalidator;

    private S3ClientRxCacheAdapterImpl(S3ClientRxCacheAdapterImpl.Builder builder) {
        logger = builder.logger;
        cacheEnabled = builder.cacheEnabled;
        memcachedClient = builder.memcachedClient;
        metricRegistry = builder.metricRegistry;
        wvCacheConfig = builder.wvCacheConfig;
        cacheInvalidator = builder.cacheInvalidator;
    }

    @Override
    public WvCacheConfig getWvCacheConfig() {
        return wvCacheConfig;
    }

    public boolean getGlobalCacheEnabled() {
        return cacheEnabled;
    }

    @Override
    public CacheInvalidator getCacheInvalidator() {
        return cacheInvalidator;
    }

    @Override
    public MemcachedClientRx getMemcachedClient() {
        return memcachedClient;
    }

    @Override
    public Maybe<JsonObject> getWithLoader(String fullKey, S3ObjectLoader loader, ContextLogger logger) {
        return ((MemcachedClientRxImpl) memcachedClient)
                .getWithLoader(Set.of(fullKey), loader, logger)
                .flatMapMaybe(resultMap -> {
                    if (resultMap.get(fullKey) != null) {
                        return Maybe.just(JsonObject.fromJson(resultMap.get(fullKey))
                                .map(json -> {
                                    JsonObject jsonObject = new JsonObject();

                                    // add only schema-defined attributes
                                    // schema-defined attributes will have "schema" prefix
                                    json.getMap().keySet().forEach(_key -> {
                                        if (_key.startsWith("schema-")) {
                                            jsonObject.put(_key.substring("schema-".length()), json.getValue(_key));
                                        }
                                    });

                                    // add data
                                    var data = json.getJsonObject("data");
                                    jsonObject.put("data", data);

                                    // if in test mode
                                    if (this.wvCacheConfig.isCacheTestMode()) {
                                        var lastUpdatedDateTime = jsonObject.getLong("lastUpdatedDateTime").toString();
                                        lastUpdatedDateTime = StringUtils.replace(lastUpdatedDateTime, "1", "2", 1);
                                        jsonObject.put("lastUpdatedDateTime", Long.valueOf(lastUpdatedDateTime));
                                    }

                                    return jsonObject;
                                }).get());
                    } else {
                        return Maybe.empty();
                    }
                });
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

        public static S3ClientRxCacheAdapterImpl.Builder newInstance() {
            return new S3ClientRxCacheAdapterImpl.Builder();
        }

        public S3ClientRxCacheAdapterImpl.Builder withMemcachedClient(MemcachedClientRx val) {
            memcachedClient = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withWvCachingEnabled(Boolean val) {
            cacheEnabled = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withWvCacheConfig(WvCacheConfig val) {
            wvCacheConfig = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withLogger(ContextLogger val) {
            logger = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withMetricRegistry(TLDBCacheMetricRegistry val) {
            metricRegistry = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withCacheInvalidator(CacheInvalidator val) {
            cacheInvalidator = val;
            return this;
        }

        public S3ClientRxCacheAdapter build() {
            return new S3ClientRxCacheAdapterImpl(this);
        }
    }
}
