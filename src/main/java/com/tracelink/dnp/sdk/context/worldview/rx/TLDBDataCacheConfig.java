package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.utils.parser.JsonObject;

/**
 * Carries the config parameters for the TLDB Data Cache.
 */
public class TLDBDataCacheConfig {
    private boolean enableTLDBDataCache = true;
    private Integer tldbDataCacheTTL = 0;

    private TLDBDataCacheConfig(Builder builder) {
        enableTLDBDataCache = builder.enableTLDBDataCache;
        tldbDataCacheTTL = builder.tldbDataCacheTTL;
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
        private boolean enableTLDBDataCache;
        private Integer tldbDataCacheTTL;

        /**
         * Constructs a builder using the supplied configMapAsJsonObject.
         *
         * @param configMapAsJsonObject The module config map as a JsonObject
         * @return the builder
         */
        public Builder from(JsonObject configMapAsJsonObject) {
            enableTLDBDataCache = configMapAsJsonObject.getBoolean(ENABLE_TLDB_DATA_CACHE,true);
            tldbDataCacheTTL = configMapAsJsonObject.getInteger(TLDB_DATA_CACHE_TTL,0);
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

        public TLDBDataCacheConfig build() {
            return new TLDBDataCacheConfig(this);
        }
    }
}
