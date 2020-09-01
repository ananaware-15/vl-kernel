package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.DirectCacheImpl;
import com.tracelink.wvcache.wvcache.DirectCacheRxImpl;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

public class MemCachedClientCache implements TLCache {
    private static final ContextLogger LOG = DnpLoggerFactory.builder()
            .createLogger(MemCachedClientCache.class);
    private static LoadingCache<WVCacheConfigurationSettings, MemcachedClient> memcachedClients;
    private static volatile boolean initialized = false;

    private MemCachedClientCache() {
    }

    private static class MemCachedClientCacheContainer {
        public static final MemCachedClientCache INSTANCE = new MemCachedClientCache();
    }

    public static MemCachedClientCache getInstance() {
        return MemCachedClientCacheContainer.INSTANCE;
    }

    /**
     * MemCachedClientCache init method
     *
     * @param vertx Opus vertx instance
     * @return Completable
     */
    public Completable init(Vertx vertx) {
        if (!initialized) {
            memcachedClients = getLoadingCache(100, 30, TimeUnit.DAYS,
                cacheConfigurationSettingsBase -> new DirectCacheImpl(
                    DirectCacheRxImpl.DirectCacheBuilder.Builder()
                        .withWvCacheConfigurationSettings(cacheConfigurationSettingsBase)
                        .withVertx(vertx)
                        .withLogger(LOG)
                        .build()));
            initialized = true;
        }
        return Completable.complete();
    }

    /**
     * Get MemcachedClient for given wvCacheConfigurationSettings
     * @param vertx Opus vertx instance
     * @param wvCacheConfigurationSettings contains envName, appName, dataspace, CacheType
     * @return SingleSource of MemcachedClient
     */
    public Single<MemcachedClient> getClient(Vertx vertx,
                                             WVCacheConfigurationSettings wvCacheConfigurationSettings) {
        return init(vertx).andThen(
            Single.fromCallable(
                () -> memcachedClients.get(wvCacheConfigurationSettings)
            ));
    }

    /**
     * Remove all memcachedClient for given appName, dataStoreType
     * @param appName application name
     * @param wvDataStoreType contains TLDB, S3,MEMCACHED
     * @return Try of void
     */
    public Try<Void> removeClientsForAppAndDataStoreType(String appName,
                                                         WVCacheConfigurationSettings.WVDataStoreType wvDataStoreType) {
        return Try.run(() -> {
            Set<WVCacheConfigurationSettings> keys = memcachedClients.asMap().keySet();
            for (WVCacheConfigurationSettings key : keys) {
                if (key != null && Objects.equals(key.getAppName(), appName)
                        && Objects.equals(key.getWvDataStoreType(), wvDataStoreType)
                ) {
                    memcachedClients.invalidate(key);
                }
            }
        });
    }
}
