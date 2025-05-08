/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.RedisTimeoutException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.reflect.FieldUtils;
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

import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient.LOGGER_CANNOT_BE_NULL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient.VERTX_CANNOT_BE_NULL;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.fail;
import static org.junit.Assert.assertNotEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RedisEnvironment.class, MPFRedisClient.class, TLRedisClientRegistry.class, MPFConfigRetriever.class})
public class MPFRedisClientTest {

    private static TLRedisClient redisClient;
    private Vertx vertx;
    private ContextLogger logger;
    private MPFConfigRetriever mpfConfigRetriever;
    private ArgumentCaptor<TLRedisClientConfig> configCaptor;
    private TLRedisClientProvider provider;

    @BeforeClass
    public static void beforeClass() throws Exception {
        mockStatic(RedisEnvironment.class);
        when(RedisEnvironment.getRedisAddr()).thenReturn("localhost");
        when(RedisEnvironment.getRedisPort()).thenReturn(42);

        MPFRedisClient.getInstance().rxGetHashFieldValue("hashkey", "fieldKey")
                .test()
                .assertFailureAndMessage(IllegalStateException.class, "MPFRedisClient instance has not been initialized");
    }

    @Before
    public void before() {
        configCaptor = ArgumentCaptor.forClass(TLRedisClientConfig.class);

        vertx = mock(Vertx.class);
        logger = spy(UnitTestUtils.createUnitTestLogger(MPFRedisClientTest.class));

        redisClient = mock(TLRedisClient.class);
        mockStatic(TLRedisClientRegistry.class);
        provider = mock(TLRedisClientProvider.class);
        when(TLRedisClientRegistry.getProvider()).thenReturn(provider);
        when(provider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(redisClient));

        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.useMpfOwnedRedisClient()).thenReturn(true);
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFConfigRetriever.class, "INSTANCE", mpfConfigRetriever, true));
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFRedisClient.class, "redisClient", redisClient, true));

        MPFRedisClient.getInstance().init(vertx, logger);
    }

    @Test
    public void testInitVertxIsNull() {
        try {
            MPFRedisClient.getInstance().init(null, logger);
            fail();
        } catch (IllegalStateException ise) {
            assertEquals(VERTX_CANNOT_BE_NULL, ise.getMessage());
        }
    }

    @Test
    public void testInitLoggerIsNull() {
        try {
            MPFRedisClient.getInstance().init(vertx, null);
            fail();
        } catch (IllegalStateException ise) {
            assertEquals(LOGGER_CANNOT_BE_NULL, ise.getMessage());
        }
    }

    @Test
    public void testSwitchFromDedicatedToNot() {
        when(mpfConfigRetriever.useMpfOwnedRedisClient()).thenReturn(false);
        when(redisClient.rxGetKey(anyString(), any(ContextLogger.class))).thenReturn(Single.just("value"));
        MPFRedisClient.getInstance().rxGetKey("key", logger).test().awaitCount(1).assertNoErrors();
        verify(provider).getClient(configCaptor.capture());
        assertEquals("default", configCaptor.getValue().getOwner());

        when(mpfConfigRetriever.useMpfOwnedRedisClient()).thenReturn(true);
        MPFRedisClient.getInstance().rxGetKey("key", logger).test().awaitCount(1).assertNoErrors();
        verify(provider, times(2)).getClient(configCaptor.capture());
        assertEquals("mpf", configCaptor.getValue().getOwner());
    }

    @Test
    public void rxGetKeyTest() {
        String hashKey = "hashKey";
        String returnVal = "returnValue";
        when(redisClient.rxGetKey(eq(hashKey), any(ContextLogger.class)))
                .thenReturn(Single.just(returnVal));

        MPFRedisClient.getInstance().rxGetKey(hashKey, logger)
                .test().assertNoErrors()
                .assertValue(returnVal);

        verify(redisClient).rxGetKey(eq(hashKey), eq(logger));
    }

    @Test
    public void rxSetKeyWithExpiryTest() {
        reset(provider);
        String hashKey = "hashKey";
        String val = "value1";
        String retVal = "OK";
        when(provider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(redisClient));
        when(redisClient.setKeyWithExpiry(anyString(), anyLong(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(retVal));

        MPFRedisClient.getInstance().setKeyWithExpiry(hashKey, 5000L, val, logger)
                .test().assertNoErrors()
                .assertValue(retVal);

        verify(redisClient).setKeyWithExpiry(eq(hashKey), eq(5000L), eq(val), eq(logger));
    }

    @Test
    public void rxGetHashFieldValueTest() {
        String hashKey = "hashKey";
        String fieldKey = "fieldKey";
        String returnVal = "returnValue";
        when(redisClient.rxGetHashFieldValue(anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(returnVal));

        MPFRedisClient.getInstance().rxGetHashFieldValue(hashKey, fieldKey)
                .test().assertNoErrors()
                .assertValue(returnVal);

        verify(redisClient).rxGetHashFieldValue(eq(hashKey), eq(fieldKey), any(ContextLogger.class));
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
        when(redisClient.rxGetMultiHashFieldValue(anyString(), anyList(), any(ContextLogger.class)))
                .thenReturn(Single.just(map));

        MPFRedisClient.getInstance().rxGetMultiHashFieldValue(hashKey, fields)
                .test()
                .assertNoErrors()
                .assertValue(map);

        verify(redisClient).rxGetMultiHashFieldValue(eq(hashKey), eq(fields), any(ContextLogger.class));
    }

    @Test
    public void rxSetMultipleHashFieldsTest() {
        String hashKey = "hashKey";
        String fieldKey = "fieldKey";
        String returnVal = "ok";
        String value = "1001";
        Map<String, String> map = Map.of(fieldKey, value);
        when(redisClient.rxSetMultipleHashFields(eq(hashKey), eq(map), any(ContextLogger.class)))
                .thenReturn(Single.just(returnVal));

        MPFRedisClient.getInstance().rxSetMultipleHashFields(hashKey, map)
                .test().assertNoErrors();

        verify(redisClient).rxSetMultipleHashFields(eq(hashKey), eq(map), any(ContextLogger.class));
    }

    @Test
    public void rxAcquireLockWithExpiryTest() {
        String lockName = "lockName";
        long waitTime = 0;
        long expiration = 60000L;
        long threadId = 1;
        when(redisClient.rxAcquireLockWithExpiry(anyString(), anyLong(), anyLong(), anyLong()))
                .thenReturn(Single.just(true));

        MPFRedisClient.getInstance().rxAcquireLockWithExpiry(lockName, waitTime, expiration, threadId)
                .test().assertNoErrors()
                .assertValue(true);

        verify(redisClient).rxAcquireLockWithExpiry(eq(lockName), eq(waitTime), eq(expiration), eq(threadId));
    }

    @Test
    public void rxReleaseLockTest() {
        String lockName = "lockName";
        long threadId = 1;
        when(redisClient.rxReleaseLock(anyString(), anyLong()))
                .thenReturn(Completable.complete());

        MPFRedisClient.getInstance().rxReleaseLock(lockName, threadId)
                .test().assertNoErrors()
                .assertComplete();

        verify(redisClient).rxReleaseLock(eq(lockName), eq(threadId));
    }

    @Test
    public void partitionLockThreadIdTest() {
        TopicPartition topicPartition = new TopicPartition("app.topic", 0);
        String consumerGroupName = "app:pipeline";
        String expectedLockName = "MPF-PARTITION-LOCK:app:pipeline:app.topic:0";
        long expiration = 60000L;
        ArgumentCaptor<Long> lockThreadCaptor = ArgumentCaptor.forClass(Long.class);
        when(redisClient.rxAcquireLockWithExpiry(anyString(), anyLong(), anyLong(), anyLong()))
                .thenReturn(Single.just(true));
        when(redisClient.rxReleaseLock(anyString(), anyLong()))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.complete())
                .thenReturn(Completable.complete())
                .thenReturn(Completable.error(new ServiceTemporaryUnavailableException("Lock not locked by current thread",
                        new IllegalMonitorStateException("Lock not acquired by this thread"))))
                .thenReturn(Completable.complete());

        MPFRedisClient.getInstance().acquireRevokedPartitionLock(topicPartition, consumerGroupName, expiration, logger)
                .test()
                .assertNoErrors()
                .assertValue(true);

        MPFRedisClient.getInstance().acquireAssignedPartitionLock(topicPartition, consumerGroupName, expiration)
                .test()
                .assertNoErrors()
                .assertValue(true);

        verify(redisClient, times(2)).rxAcquireLockWithExpiry(eq(expectedLockName), eq(0L), eq(expiration), lockThreadCaptor.capture());
        List<Long> capturedThreadIds = lockThreadCaptor.getAllValues();

        MPFRedisClient.getInstance().releaseRevokedPartitionLock(topicPartition, consumerGroupName, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertComplete();
        verify(redisClient, times(4)).rxReleaseLock(eq(expectedLockName), eq(capturedThreadIds.get(0)));

        MPFRedisClient.getInstance().releaseAssignedPartitionLock(topicPartition, consumerGroupName)
                .test()
                .assertNoErrors()
                .assertComplete();
        verify(redisClient).rxReleaseLock(eq(expectedLockName), eq(capturedThreadIds.get(1)));
        assertNotEquals(capturedThreadIds.get(0), capturedThreadIds.get(1));
    }

    @Test
    public void acquirePartitionLockErrorTest() {
        TopicPartition topicPartition = new TopicPartition("app.topic", 0);
        String consumerGroupName = "app:pipeline";
        String expectedLockName = "MPF-PARTITION-LOCK:app:pipeline:app.topic:0";
        long expiration = 60000L;
        when(redisClient.rxAcquireLockWithExpiry(anyString(), anyLong(), anyLong(), anyLong()))
                .thenReturn(Single.just(false));
        MPFRedisClient.getInstance().acquireRevokedPartitionLock(topicPartition, consumerGroupName, expiration, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(false);
        verify(redisClient, times(4)).rxAcquireLockWithExpiry(eq(expectedLockName), eq(0L), eq(expiration), anyLong());
        MPFRedisClient.getInstance().acquireAssignedPartitionLock(topicPartition, consumerGroupName, expiration)
                .test()
                .assertNoErrors()
                .assertValue(false);
        verify(redisClient, times(5)).rxAcquireLockWithExpiry(eq(expectedLockName), eq(0L), eq(expiration), anyLong());

        when(redisClient.rxAcquireLockWithExpiry(anyString(), anyLong(), anyLong(), anyLong()))
                .thenReturn(Single.error(new RedisTimeoutException("Error connecting to redis.")));
        MPFRedisClient.getInstance().acquireRevokedPartitionLock(topicPartition, consumerGroupName, expiration, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(false);
        verify(redisClient, times(9)).rxAcquireLockWithExpiry(eq(expectedLockName), eq(0L), eq(expiration), anyLong());
        MPFRedisClient.getInstance().acquireAssignedPartitionLock(topicPartition, consumerGroupName, expiration)
                .test()
                .assertError(RedisTimeoutException.class);
        verify(redisClient, times(10)).rxAcquireLockWithExpiry(eq(expectedLockName), eq(0L), eq(expiration), anyLong());
    }

    @Test
    public void releasePartitionLockErrorTest() {
        TopicPartition topicPartition = new TopicPartition("app.topic", 0);
        String consumerGroupName = "app:pipeline";
        String expectedLockName = "MPF-PARTITION-LOCK:app:pipeline:app.topic:0";
        when(redisClient.rxReleaseLock(anyString(), anyLong()))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.error(new RedisTimeoutException("Error connecting to redis.")));
        MPFRedisClient.getInstance().releaseRevokedPartitionLock(topicPartition, consumerGroupName, logger)
                .test()
                .awaitCount(1)
                .assertError(RedisTimeoutException.class);
        verify(redisClient, times(5)).rxReleaseLock(eq(expectedLockName), anyLong());
        MPFRedisClient.getInstance().releaseAssignedPartitionLock(topicPartition, consumerGroupName)
                .test()
                .awaitCount(1)
                .assertError(RedisTimeoutException.class);
        verify(redisClient, times(9)).rxReleaseLock(eq(expectedLockName), anyLong());
    }
}
