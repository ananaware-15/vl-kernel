package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

public class MemCachedClientDelegateCache implements TLCache {
    private static LoadingCache<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClients;
    private static volatile boolean initialized = false;

    private MemCachedClientDelegateCache() {
    }

    private static class MemCachedClientDelegateCacheContainer {
        public static final MemCachedClientDelegateCache INSTANCE = new MemCachedClientDelegateCache();
    }

    public static MemCachedClientDelegateCache getInstance() {
        return MemCachedClientDelegateCacheContainer.INSTANCE;
    }

    /**
     * MemCachedClientDelegateCache init method
     * @param vertx Opus vertx instance
     * @return Completable
     */
    public Completable init(Vertx vertx) {
        if (!initialized) {
            memcachedClients = getLoadingCache(100, 30, TimeUnit.DAYS,
                cacheConfigurationSettingsBase -> MemcachedClientDelegate.builder()
                    .withWvCacheConfigurationSettings(cacheConfigurationSettingsBase)
                    .withVertx(vertx)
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
    public Single<MemcachedClientDelegate> getClient(Vertx vertx,
                                               WVCacheConfigurationSettings wvCacheConfigurationSettings) {
        return init(vertx).andThen(
            Single.fromCallable(
                () -> memcachedClients.get(wvCacheConfigurationSettings)
            ));
    }

    /**
     * Remove all MemcachedClientRx for given appName, dataStoreType
     * @param appName application name
     * @return Try of void
     */
    public Try<Void> removeClientsForApp(String appName) {
        return Try.run(() -> {
            Set<WVCacheConfigurationSettings> keys = memcachedClients.asMap().keySet();
            for (WVCacheConfigurationSettings key : keys) {
                if (key != null && Objects.equals(key.getAppName(), appName)) {
                    memcachedClients.invalidate(key);
                }
            }
        });
    }
}
