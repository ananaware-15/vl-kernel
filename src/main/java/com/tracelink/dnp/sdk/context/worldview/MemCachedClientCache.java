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
     * @return Try of void
     */
    public Try<Void> init(Vertx vertx) {
        return Try.run(() -> {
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
        });
    }

    /**
     * Get MemcachedClient for given wvCacheConfigurationSettings
     * @param vertx Opus vertx instance
     * @param wvCacheConfigurationSettings contains envName, appName, dataspace, CacheType
     * @return Try of MemcachedClient
     */
    public Try<MemcachedClient> getClient(Vertx vertx,
                                             WVCacheConfigurationSettings wvCacheConfigurationSettings) {
        return init(vertx).mapTry(() -> memcachedClients.get(wvCacheConfigurationSettings));
    }

    /**
     * Remove all memcachedClient for given appName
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
