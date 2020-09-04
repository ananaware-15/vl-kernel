package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.powermock.reflect.Whitebox;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.vertx.reactivex.core.Vertx;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

public class MemCachedClientDelegateCacheTest {

    private static Vertx vertx;
    private static String testAppName = "testApp";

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
    }

    @After
    public void tearDown() {
    }

    @Test
    public void testGetClient() {
        int repeat = RandomUtils.nextInt(1, 20);

        for (int i = 0; i < repeat; ++i) {
            int curCachedClientNum = getCachedClientSize();
            MemCachedClientDelegateCache.getInstance()
                .getClient(vertx, generateRandomWVCacheConfigSettings())
                .doOnSuccess(memcachedClientDelegate -> {
                    assertTrue(initialized());
                    assertEquals(curCachedClientNum + 1, getCachedClientSize());
                })
                .test()
                .assertNoErrors()
                .awaitDone(5L, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRemoveClientsForApp() {
        int repeat = RandomUtils.nextInt(1, 20);

        for (int i = 0; i < repeat; ++i) {
            int curCachedClientNum = getCachedClientSize();
            MemCachedClientDelegateCache.getInstance()
                .getClient(vertx, generateRandomWVCacheConfigSettings())
                .doOnSuccess(memcachedClientDelegate -> {
                    assertTrue(initialized());
                    assertEquals(curCachedClientNum + 1, getCachedClientSize());
                })
                .test()
                .assertNoErrors()
                .awaitDone(5L, TimeUnit.SECONDS);
        }

        MemCachedClientDelegateCache.getInstance()
            .removeClientsForApp(testAppName)
            .onSuccess(() -> {
                assertEquals(0, getCachedClientSize());
            });

    }

    private WVCacheConfigurationSettings generateRandomWVCacheConfigSettings() {
        String appName = testAppName;
        String envName = RandomStringUtils.randomAlphabetic(36);
        String dataspace = RandomStringUtils.randomAlphabetic(36);
        WVCacheConfigurationSettings settingsBase = WVCacheConfigurationSettings
            .ofWVDataStore(WVCacheConfigurationSettings.WVDataStoreType.MEMCACHED)
            .setAppName(appName)
            .setEnvName(envName)
            .setDataspace(dataspace)
            .build();
        return settingsBase;
    }

    private Boolean initialized() {
        return Whitebox.getInternalState(MemCachedClientDelegateCache.class, "initialized");
    }

    private LoadingCache<WVCacheConfigurationSettings, MemcachedClientDelegate> getMemcachedClients() {
        return Whitebox.getInternalState(MemCachedClientDelegateCache.class, "memcachedClients");
    }

    private int getCachedClientSize() {
        return Try.ofNullable(getMemcachedClients())
            .map(LoadingCache::asMap)
            .map(Map::size)
            .orElse(0);
    }
}