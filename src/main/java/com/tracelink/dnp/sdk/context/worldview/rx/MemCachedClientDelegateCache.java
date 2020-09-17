package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Map;

import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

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
            if (!memcachedClientDelegateMap.containsKey(wvCacheConfigurationSettings)) {
                memcachedClientDelegateMap.put(wvCacheConfigurationSettings,
                        MemcachedClientDelegate.builder()
                            .withWvCacheConfigurationSettings(wvCacheConfigurationSettings)
                            .withVertx(vertx)
                            .build());
            }
            return memcachedClientDelegateMap.get(wvCacheConfigurationSettings);
        });
    }
}
