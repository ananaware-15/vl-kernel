
/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.memcached;

import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import io.reactivex.Single;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({TLMemcachedProviderImpl.class})
public class TLMemcachedProviderImplTest {

    private TLMemcachedClientImpl memcachedClient;
    private TLMemcachedClientConfig config;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLMemcachedProviderImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLMemcachedProviderImplTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        memcachedClient = mock(TLMemcachedClientImpl.class);
        when(memcachedClient.init()).thenReturn(Single.just(memcachedClient));

        config = new TLMemcachedClientConfig()
                .withDataspace("default")
                .withEnvironment("local")
                .withAppName("test-app");

        PowerMockito.whenNew(TLMemcachedClientImpl.class).withAnyArguments().thenReturn(memcachedClient);
    }

    @Test
    public void testGetClient() {
        new TLMemcachedProviderImpl().getClient(config)
                .test()
                .assertNoErrors()
                .assertValue(memcachedClient::equals);

        verify(memcachedClient).init();
    }
}
