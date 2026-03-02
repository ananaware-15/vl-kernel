
/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.memcached;

import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.wvcache.utils.MemCachedEnvironment;
import net.spy.memcached.ClientMode;
import net.spy.memcached.ConnectionFactory;
import net.spy.memcached.ConnectionFactoryBuilder;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.internal.GetFuture;
import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.metrics.MetricType;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Objects;

import static com.tracelink.dnp.sdk.memcached.TLMemcachedClientImpl.GENERAL_EC_MEMCACHE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyNew;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({TLMemcachedClientImpl.class, MemCachedEnvironment.class})
public class TLMemcachedClientImplTest {

    private TLMemcachedClientImpl tlMemcachedClient;
    private MemcachedClient memcachedClient;
    private TLMemcachedClientConfig config;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLMemcachedClientImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLMemcachedClientImplTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        memcachedClient = mock(MemcachedClient.class);

        config = new TLMemcachedClientConfig()
                .withDataspace("default")
                .withEnvironment("local")
                .withAppName("test-app");

        tlMemcachedClient = new TLMemcachedClientImpl(config);
        whenNew(MemcachedClient.class).withAnyArguments().thenReturn(memcachedClient);
    }

    @Test
    public void testInitDynamic() throws Exception {
        mockStatic(MemCachedEnvironment.class);
        when(MemCachedEnvironment.getMemCachedServerAddress(any(ContextLogger.class)))
                .thenReturn(GENERAL_EC_MEMCACHE + ":11211");
        ConnectionFactoryBuilder builder = spy(new ConnectionFactoryBuilder());
        whenNew(ConnectionFactoryBuilder.class).withNoArguments().thenReturn(builder);
        ArgumentCaptor<ConnectionFactory> factoryCaptor = ArgumentCaptor.forClass(ConnectionFactory.class);
        initClient();

        verifyNew(MemcachedClient.class).withArguments(factoryCaptor.capture(), anyList());
        verifyNew(ConnectionFactoryBuilder.class).withNoArguments();
        verify(builder).setProtocol(eq(ConnectionFactoryBuilder.Protocol.TEXT));
        verify(builder).setFailureMode(eq(FailureMode.Retry));
        verify(builder).setEnableMetrics(eq(MetricType.OFF));
        verify(builder, never()).setOpQueueMaxBlockTime(anyLong());
        verify(builder, never()).setOpTimeout(anyLong());
        verify(builder, never()).setReadBufferSize(anyInt());
        verify(builder).setMaxReconnectDelay(eq(500L));
        verify(builder, never()).setTimeoutExceptionThreshold(anyInt());
        verify(builder, never()).setAuthWaitTime(anyLong());
        verify(builder).setClientMode(eq(ClientMode.Dynamic));
    }

    @Test
    public void testInitStatic() throws Exception {
        initClient();

        verifyNew(MemcachedClient.class).withArguments(anyList());
    }

    @Test
    public void testGet() throws Exception {
        GetFuture<Object> future = mock(GetFuture.class);
        when(future.get()).thenReturn("value1");
        when(memcachedClient.asyncGet(anyString())).thenReturn(future);
        initClient();

        tlMemcachedClient.get("key1").test().assertNoErrors().assertValue("value1"::equals);

        verify(memcachedClient).asyncGet(eq("key1"));
    }

    @Test
    public void testSet() throws Exception {
        OperationFuture<Boolean> future = mock(OperationFuture.class);
        when(future.get()).thenReturn(true);
        when(memcachedClient.set(anyString(), anyInt(), anyString())).thenReturn(future);
        initClient();

        tlMemcachedClient.set("setKey", "setValue", 43200).test()
                .assertNoErrors()
                .assertValue(Boolean.TRUE::equals);

        verify(memcachedClient).set(eq("setKey"), eq(43200), eq("setValue"));
    }

    @Test
    public void testDelete() throws Exception {
        OperationFuture<Boolean> future = mock(OperationFuture.class);
        when(future.get()).thenReturn(true);
        when(memcachedClient.delete(anyString())).thenReturn(future);
        initClient();

        tlMemcachedClient.delete("deleteKey").test()
                .assertNoErrors()
                .assertValue(Boolean.TRUE::equals);

        verify(memcachedClient).delete(eq("deleteKey"));
    }

    private void initClient() {
        tlMemcachedClient.init().test().assertNoErrors()
                .assertValue(Objects::nonNull);
    }
}
