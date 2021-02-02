package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.rx.datacache.DataCacheConfig;

/**
 * Carries the config parameters for the TLDB Data Cache.
 */
public class TLDBDataCacheConfig implements DataCacheConfig {
    private boolean cacheTestMode = false;
    private boolean enableTLDBDataCache = true;
    private Integer tldbDataCacheTTL = 86400;

    private TLDBDataCacheConfig(Builder builder) {
        enableTLDBDataCache = builder.enableTLDBDataCache;
        tldbDataCacheTTL = builder.tldbDataCacheTTL;
        cacheTestMode = builder.cacheTestMode;
    }

    public boolean isCacheTestMode() {
        return cacheTestMode;
    }

    public boolean isEnableTLDBDataCache() {
        return enableTLDBDataCache;
    }

    public Integer getTldbDataCacheTTL() {
        return tldbDataCacheTTL;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builder class
     */
    public static class Builder {
        private static final String ENABLE_TLDB_DATA_CACHE = "enableTLDBDataCache";
        private static final String TLDB_DATA_CACHE_TTL = "tldbDataCacheTTL";
        private static final String ENABLE_TLDB_DATA_CACHE_TEST_MODE = "enableTLDBDataCacheTestMode";
        private boolean enableTLDBDataCache;
        private Integer tldbDataCacheTTL;
        private boolean cacheTestMode = false;

        /**
         * Constructs a builder using the supplied configMapAsJsonObject.
         *
         * @param configMapAsJsonObject The module config map as a JsonObject
         * @return the builder
         */
        public Builder from(JsonObject configMapAsJsonObject) {
            enableTLDBDataCache = configMapAsJsonObject.getBoolean(ENABLE_TLDB_DATA_CACHE,false);
            tldbDataCacheTTL = configMapAsJsonObject.getInteger(TLDB_DATA_CACHE_TTL,0);
            cacheTestMode = configMapAsJsonObject.getBoolean(ENABLE_TLDB_DATA_CACHE_TEST_MODE, false);
            return this;
        }

        public Builder withEnableTLDBDataCache(boolean enableTLDBDataCache) {
            this.enableTLDBDataCache = enableTLDBDataCache;
            return this;
        }

        public Builder withTldbDataCacheTTL(Integer tldbDataCacheTTL) {
            this.tldbDataCacheTTL = tldbDataCacheTTL;
            return this;
        }

        public Builder withCacheTestMode(boolean val) {
            this.cacheTestMode = val;
            return this;
        }

        public TLDBDataCacheConfig build() {
            return new TLDBDataCacheConfig(this);
        }
    }
}
