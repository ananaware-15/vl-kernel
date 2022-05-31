package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.metric.MetricClient;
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
     * @param metricClient the metricClient for the MemcachedClientDelegate to use
     * @param wvCacheConfigurationSettings contains appName, envName, dataspace, etc
     * @param memcachedClientDelegateMap concurrentMap used to store memcachedDelegate
     * @return Single of the MemcachedClientDelegate
     */
    public static Single<MemcachedClientDelegate> getMemCachedDelegate(Vertx vertx,
                             MetricClient metricClient,
                             WVCacheConfigurationSettings wvCacheConfigurationSettings,
                             Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
                                                                           memcachedClientDelegateMap) {
        return Single.fromCallable(() -> {
            if (isNull(memcachedClientDelegateMap)) {
                throw new IllegalArgumentException("memcachedClientDelegateMap is null");
            }
            memcachedClientDelegateMap.computeIfAbsent(wvCacheConfigurationSettings,
                    key -> MemcachedClientDelegate.builder()
                            .withWvCacheConfigurationSettings(wvCacheConfigurationSettings)
                            .withVertx(vertx)
                            .withMetricClient(metricClient)
                            .build());
            return memcachedClientDelegateMap.get(wvCacheConfigurationSettings);
        }).subscribeOn(Schedulers.io());
    }

}
