package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.context.worldview.rx.MemCachedClientDelegateCache.getMemCachedDelegate;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;

public class MemCachedClientDelegateCacheTest {

    private static Vertx vertx;
    private static MetricClient metricClient;
    private static Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;

    @BeforeClass
    public static void setUp() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s",
            MemCachedClientDelegateCacheTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s",
            MemCachedClientDelegateCacheTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = mock(Vertx.class);
        metricClient = mock(MetricClient.class);
        memcachedClientDelegateMap = Maps.newConcurrentMap();
    }

    @After
    public void tearDown() {
    }

    @Test
    public void testGetMemCachedDelegate() {
        int repeat = RandomUtils.nextInt(1, 20);

        for (int i = 0; i < repeat; ++i) {
            int curCachedClientNum = memcachedClientDelegateMap.size();
            getMemCachedDelegate(vertx, metricClient, generateRandomWVCacheConfigSettings(), memcachedClientDelegateMap)
                .doOnSuccess(memcachedClientDelegate -> {
                    assertEquals(curCachedClientNum + 1, memcachedClientDelegateMap.size());
                })
                .test()
                .assertNoErrors()
                .awaitDone(5L, TimeUnit.SECONDS);
        }
    }

    private WVCacheConfigurationSettings generateRandomWVCacheConfigSettings() {
        String testAppName = "testApp";
        String envName = RandomStringUtils.randomAlphabetic(36);
        String dataspace = RandomStringUtils.randomAlphabetic(36);
        return WVCacheConfigurationSettings
            .ofWVDataStore(WVCacheConfigurationSettings.WVDataStoreType.MEMCACHED)
            .setAppName(testAppName)
            .setEnvName(envName)
            .setDataspace(dataspace)
            .build();
    }
}