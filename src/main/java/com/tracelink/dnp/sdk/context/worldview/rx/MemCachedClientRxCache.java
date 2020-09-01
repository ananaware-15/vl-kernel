package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.DirectCacheRxImpl;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

public class MemCachedClientRxCache implements TLCache {
    private static final ContextLogger LOG = DnpLoggerFactory.builder()
            .createLogger(com.tracelink.dnp.sdk.context.worldview.MemCachedClientCache.class);
    private static LoadingCache<WVCacheConfigurationSettings, MemcachedClientRx> memcachedClients;
    private static volatile boolean initialized = false;

    private MemCachedClientRxCache() {
    }

    private static class MemCachedClientRxCacheContainer {
        public static final MemCachedClientRxCache INSTANCE = new MemCachedClientRxCache();
    }

    public static MemCachedClientRxCache getInstance() {
        return MemCachedClientRxCache.MemCachedClientRxCacheContainer.INSTANCE;
    }

    /**
     * MemCachedClientRxCache init method
     * @param vertx Opus vertx instance
     * @return Completable
     */
    public Completable init(Vertx vertx) {
        if (!initialized) {
            memcachedClients = getLoadingCache(100, 30, TimeUnit.DAYS,
                cacheConfigurationSettingsBase -> DirectCacheRxImpl.DirectCacheBuilder.Builder()
                    .withWvCacheConfigurationSettings(cacheConfigurationSettingsBase)
                    .withVertx(vertx)
                    .withLogger(LOG)
                    .build()
            );
            initialized = true;
        }
        return Completable.complete();
    }

    /**
     * Get MemcachedClientRx for given wvCacheConfigurationSettings
     * @param vertx Opus vertx instance
     * @param wvCacheConfigurationSettings contains envName, appName, dataspace, CacheType
     * @return SingleSource of MemcachedClientRx
     */
    public Single<MemcachedClientRx> getClient(Vertx vertx,
                                               WVCacheConfigurationSettings wvCacheConfigurationSettings) {
        return init(vertx).andThen(
            Single.fromCallable(
                () -> memcachedClients.get(wvCacheConfigurationSettings)
            ));
    }

    /**
     * Remove all MemcachedClientRx for given appName, dataStoreType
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
