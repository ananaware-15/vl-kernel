/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.redis;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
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

import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RedisEnvironment.class, MPFRedisClient.class})
public class MPFRedisClientTest {

    private static RedisClient redisClient;
    private static Vertx vertx;
    private static ContextLogger logger;

    @BeforeClass
    public static void beforeClass() throws Exception {
        PowerMockito.mockStatic(RedisEnvironment.class);
        when(RedisEnvironment.getRedisAddr()).thenReturn("localhost");
        when(RedisEnvironment.getRedisPort()).thenReturn(42);

        vertx = mock(Vertx.class);
        logger = mock(ContextLogger.class);
        redisClient = mock(RedisClient.class);
        whenNew(RedisClient.class).withArguments("localhost", 42, vertx)
                .thenReturn(redisClient);

        MPFRedisClient.getInstance().rxGetHashFieldValue("hashkey", "feildKey")
                .test()
                .assertFailureAndMessage(IllegalStateException.class, "MPFRedisClient instance has not been initialized");

        MPFRedisClient.getInstance().init(vertx, logger);
    }

    @Before
    public void beforeEach() throws Exception {

    }

    @Test
    public void rxGetHashFieldValueTest() {
        String hashKey = "hashKey";
        String fieldKey = "fieldKey";
        String returnVal = "returnValue";
        when(redisClient.rxGetHashFieldValue(eq(hashKey), eq(fieldKey)))
                .thenReturn(Single.just(returnVal));

        MPFRedisClient.getInstance().rxGetHashFieldValue(hashKey, fieldKey)
                .test().assertNoErrors()
                .assertValue(returnVal);

        verify(redisClient).rxGetHashFieldValue(eq(hashKey), eq(fieldKey));
    }

    @Test
    public void rxGetMultiHashFieldValueTest() {
        String hashKey = "hashKey";
        String fieldKey1 = "fieldKey1";
        String fieldKey2 = "fieldKey2";
        String fieldKey3 = "fieldKey3";
        String value1 = "1001";
        String value2 = "1002";
        String value3 = "1003";
        List<String> fields = List.of(fieldKey1, fieldKey2, fieldKey3);
        Map<String, String> map = Map.of(fieldKey1, value1, fieldKey2, value2, fieldKey3, value3);
        when(redisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.just(map));

        MPFRedisClient.getInstance().rxGetMultiHashFieldValue(hashKey, fields)
                .test()
                .assertNoErrors()
                .assertValue(map);

        verify(redisClient).rxGetMultiHashFieldValue(eq(hashKey), eq(fields));
    }

    @Test
    public void rxSetMultipleHashFieldsTest() {
        String hashKey = "hashKey";
        String fieldKey = "fieldKey";
        String returnVal = "ok";
        String value = "1001";
        Map<String, String> map = Map.of(fieldKey, value);
        when(redisClient.rxSetMultipleHashFields(eq(hashKey), eq(map)))
                .thenReturn(Single.just(returnVal));

        MPFRedisClient.getInstance().rxSetMultipleHashFields(hashKey, map)
                .test().assertNoErrors();

        verify(redisClient).rxSetMultipleHashFields(eq(hashKey), eq(map));
    }
}
