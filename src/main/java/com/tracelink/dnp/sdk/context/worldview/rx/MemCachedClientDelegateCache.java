package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;

import static java.util.Objects.isNull;

public class MemCachedClientDelegateCache {

    /**
     * Get MemcachedDelegate from memcachedClientDelegateMap,
     * create and put into map if entry doesn't exist
     * @param vertx Opus vertx instance
     * @param wvCacheConfigurationSettings contains appName, envName, dataspace, etc
     * @param memcachedClientDelegateMap concurrentMap used to store memcachedDelegate
     * @return Single of the MemcachedClientDelegate
     */
    public static Single<MemcachedClientDelegate> getMemCachedDelegate(Vertx vertx,
                             WVCacheConfigurationSettings wvCacheConfigurationSettings,
                             Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
                                                                           memcachedClientDelegateMap) {
        return Single.fromCallable(() -> {
            if (isNull(memcachedClientDelegateMap)) {
                throw new IllegalArgumentException("memcachedClientDelegateMap is null");
            }
            memcachedClientDelegateMap.putIfAbsent(wvCacheConfigurationSettings,
                    MemcachedClientDelegate.builder()
                        .withWvCacheConfigurationSettings(wvCacheConfigurationSettings)
                        .withVertx(vertx)
                        .withMetricClient(DefaultMetricRegistry.instance())
                        .build());
            return memcachedClientDelegateMap.get(wvCacheConfigurationSettings);
        }).subscribeOn(Schedulers.io());
    }

}
