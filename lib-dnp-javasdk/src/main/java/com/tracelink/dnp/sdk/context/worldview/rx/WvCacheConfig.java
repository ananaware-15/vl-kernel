package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.rx.datacache.DataCacheConfig;
import com.tracelink.wvcache.rx.querycache.QueryCacheConfig;

import java.util.List;

/**
 * Carries the config parameters for the Wv Cache.
 */
public class WvCacheConfig implements DataCacheConfig, QueryCacheConfig {
    private boolean cacheTestMode = false;
    private boolean enableTLDBDataCache = true;
    private Integer tldbDataCacheTTL = 86400;
    private boolean enableTLDBQueryCache = true;
    private Integer tldbQueryCacheTTL = 86400;
    private boolean enableS3DataCache = true;
    private Integer cacheMaxValueSize = 1048576;
    private List<String> excludedSchemaIds;
    private Integer cacheWriteLockExpiryTimeS3 = 5;
    private Integer cacheReadLockExpiryTime = 10;
    private Integer numberOfThreadForCacheLocking = 5;

    private WvCacheConfig(Builder builder) {
        enableTLDBDataCache = builder.enableTLDBDataCache;
        tldbDataCacheTTL = builder.tldbDataCacheTTL;
        enableTLDBQueryCache = builder.enableTLDBQueryCache;
        tldbQueryCacheTTL = builder.tldbQueryCacheTTL;
        cacheTestMode = builder.cacheTestMode;
        enableS3DataCache = builder.enableS3Cache;
        cacheMaxValueSize = builder.cacheMaxValueSize;
        excludedSchemaIds = builder.excludedSchemaIds;
        cacheWriteLockExpiryTimeS3 = builder.cacheWriteLockExpiryTimeS3;
        cacheReadLockExpiryTime = builder.cacheReadLockExpiryTime;
        numberOfThreadForCacheLocking = builder.numberOfThreadForCacheLocking;

    }

    public boolean isCacheTestMode() {
        return cacheTestMode;
    }

    @Override
    public List<String> getExcludedSchemaIds() {
        return excludedSchemaIds;
    }

    public boolean isEnableTLDBDataCache() {
        return enableTLDBDataCache;
    }

    public Integer getTldbDataCacheTTL() {
        return tldbDataCacheTTL;
    }

    public boolean isEnableTLDBQueryCache() {
        return enableTLDBQueryCache;
    }

    public Integer getTldbQueryCacheTTL() {
        return tldbQueryCacheTTL;
    }

    public boolean isEnableS3DataCache() {
        return enableS3DataCache;
    }

    public Integer getCacheMaxValueSize() {
        return cacheMaxValueSize;
    }

    public Integer getCacheWriteLockExpiryTimeS3() {
        return cacheWriteLockExpiryTimeS3;
    }

    public Integer getCacheReadLockExpiryTime() {
        return cacheReadLockExpiryTime;
    }

    @Override
    public Integer getNumberOfThreadsForCacheLocking() { 
        return numberOfThreadForCacheLocking; 
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builder class
     */
    public static class Builder {
        private static final String ENABLE_TLDB_DATA_CACHE = "enableTLDBDataCache";
        private static final String ENABLE_S3_CACHE = "enableS3DataCache";
        private static final String TLDB_DATA_CACHE_TTL = "tldbDataCacheTTL";
        private static final String ENABLE_TLDB_QUERY_CACHE = "enableTLDBQueryCache";
        private static final String TLDB_QUERY_CACHE_TTL = "tldbQueryCacheTTL";
        private static final String ENABLE_TLDB_DATA_CACHE_TEST_MODE = "enableTLDBDataCacheTestMode";
        private static final String CACHE_MAX_VALUE_SIZE = "cacheMaxValueSize";
        private static final String EXCLUDED_SCHEMA_IDS = "excludedSchemaIds";
        private static final String CACHE_WRITE_LOCK_EXPIRY_TIME_S3 = "cacheWriteLockExpiryTimeS3";
        private static final String CACHE_READ_LOCK_EXPIRY_TIME = "cacheReadLockExpiryTime";
        private static final String NUMBER_OF_THREAD_FOR_CACHE_LOCKING = "numberOfThreadForCacheLocking";

        private boolean enableTLDBDataCache = false;
        private Integer tldbDataCacheTTL = 86400;
        private boolean enableTLDBQueryCache = false;
        private Integer tldbQueryCacheTTL = 86400;
        private boolean enableS3Cache = false;
        private boolean cacheTestMode = false;
        private Integer cacheMaxValueSize = 1048576;
        private List<String> excludedSchemaIds = List.of();
        private Integer cacheWriteLockExpiryTimeS3 = 5;
        private Integer cacheReadLockExpiryTime = 10;
        private Integer numberOfThreadForCacheLocking = 5;

        /**
         * Constructs a builder using the supplied configMapAsJsonObject.
         *
         * @param configMapAsJsonObject The module config map as a JsonObject
         * @return the builder
         */
        public Builder from(JsonObject configMapAsJsonObject) {
            enableTLDBDataCache = configMapAsJsonObject.getBoolean(ENABLE_TLDB_DATA_CACHE,false);
            tldbDataCacheTTL = configMapAsJsonObject.getInteger(TLDB_DATA_CACHE_TTL,86400);
            enableTLDBQueryCache = configMapAsJsonObject.getBoolean(ENABLE_TLDB_QUERY_CACHE,false);
            tldbQueryCacheTTL = configMapAsJsonObject.getInteger(TLDB_QUERY_CACHE_TTL,86400);
            enableS3Cache = configMapAsJsonObject.getBoolean(ENABLE_S3_CACHE, false);
            cacheTestMode = configMapAsJsonObject.getBoolean(ENABLE_TLDB_DATA_CACHE_TEST_MODE, false);
            cacheMaxValueSize = configMapAsJsonObject.getInteger(CACHE_MAX_VALUE_SIZE, 1048576);
            excludedSchemaIds = configMapAsJsonObject.getJsonArray(EXCLUDED_SCHEMA_IDS) == null ? List.of() :
                    (List<String>) configMapAsJsonObject.getJsonArray(EXCLUDED_SCHEMA_IDS).getList();
            cacheWriteLockExpiryTimeS3 = configMapAsJsonObject.getInteger(CACHE_WRITE_LOCK_EXPIRY_TIME_S3, 5);
            cacheReadLockExpiryTime = configMapAsJsonObject.getInteger(CACHE_READ_LOCK_EXPIRY_TIME, 10);
            numberOfThreadForCacheLocking = configMapAsJsonObject.getInteger(NUMBER_OF_THREAD_FOR_CACHE_LOCKING, 5);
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

        public Builder withEnableTLDBQueryCache(boolean enableTLDBDataCache) {
            this.enableTLDBQueryCache = enableTLDBDataCache;
            return this;
        }

        public Builder withTldbQueryCacheTTL(Integer tldbQueryCacheTTL) {
            this.tldbQueryCacheTTL = tldbQueryCacheTTL;
            return this;
        }

        public Builder withEnableS3Cache(boolean enableS3Cache) {
            this.enableS3Cache = enableS3Cache;
            return this;
        }

        public Builder withCacheMaxValueSize(Integer cacheMaxValueSize) {
            this.cacheMaxValueSize = cacheMaxValueSize;
            return this;
        }

        public Builder withCacheTestMode(boolean val) {
            this.cacheTestMode = val;
            return this;
        }

        public Builder withExcludedSchemaIds(List<String> excludedSchemaIds) {
            this.excludedSchemaIds = excludedSchemaIds;
            return this;
        }

        public Builder withCacheWriteLockExpiryTimeS3(Integer cacheWriteLockExpiryTimeS3) {
            this.cacheWriteLockExpiryTimeS3 = cacheWriteLockExpiryTimeS3;
            return this;
        }

        public Builder withCacheReadLockExpiryTime(Integer cacheReadLockExpiryTime) {
            this.cacheReadLockExpiryTime = cacheReadLockExpiryTime;
            return this;
        }

        public Builder withNumberOfThreadForCacheLocking(Integer numberOfThreadForCacheLocking) {
            this.numberOfThreadForCacheLocking = numberOfThreadForCacheLocking;
            return this;
        }

        public WvCacheConfig build() {
            return new WvCacheConfig(this);
        }
    }
}
