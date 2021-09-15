/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.kafka.client.admin.TLKafkaClient;
import com.tracelink.wvcache.utils.RedisWrapper;

import org.apache.kafka.clients.admin.AdminClient;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentMatchers;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Properties;

import io.reactivex.Single;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Test cases for kafka health checks.
 * Created by alyman on 01Sep2021
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({DefaultMetricRegistry.class, TLKafkaClient.class, AdminClient.class, TLRedisClientRegistry.class, KafkaHealthCheck.class})
public class KafkaHealthCheckTest {
    private static final ContextLogger LOGGER = UnitTestUtils.createUnitTestLogger(RedisHealthCheckTest.class);
    private static Vertx vertx;
    private static TLKafkaClient kafkaClient;
    private KafkaHealthCheck kafkaHealthCheck;

    @BeforeClass
    public static void beforeAll() {
        vertx = Vertx.vertx();
        VertxUtils.getInstance().init(vertx);
    }

    @Before
    public void beforeEach() throws Exception {
        MetricTestUtils.setupRegistry();
        mockStatic(AdminClient.class);

        kafkaClient = mock(TLKafkaClient.class);
        PowerMockito.whenNew(TLKafkaClient.class).withAnyArguments().thenReturn(kafkaClient);
        TLRedisClient redisClient = PowerMockito.mock(TLRedisClient.class);
        TLRedisClientProvider clientProvider = PowerMockito.mock(TLRedisClientProvider.class);
        PowerMockito.when(clientProvider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(redisClient));

        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        PowerMockito.when(TLRedisClientRegistry.getProvider()).thenReturn(clientProvider);
        when(redisClient.rxGetHashFieldValue(anyString(), anyString()))
                .thenReturn(Single.just("testaddress"));
        PowerMockito.when(AdminClient.create(ArgumentMatchers.any(Properties.class)))
                .thenReturn(mock(AdminClient.class));
        kafkaHealthCheck = new KafkaHealthCheck(vertx, LOGGER);
    }

    @Test
    public void testHealthy() {
        // Set response for success
        setupTopicsResponse(true);

        checkHealth();

        // Sleep a second and check again
        TestUtils.sleep(1000);
        checkHealth();
    }

    @Test
    public void testUnhealthy() {
        // Set response for success
        setupTopicsResponse(true);

        checkHealth();

        // Set response for failure
        setupTopicsResponse(false);

        // Sleep a second and try again
        TestUtils.sleep(1000);
        try {
            checkHealth();
            fail("Health check should have failed");
        } catch (Exception ex) {
            // Success
        }
    }

    private void setupTopicsResponse(boolean success) {
        var stubbing = when(kafkaClient.listAllTopicNames());
        if (success) {
            stubbing.thenReturn(Single.just(new HashSet<>(Arrays.asList("test"))));
        } else {
            stubbing.thenReturn(Single.error(new RuntimeException("Expected error")));
        }
    }

    private void checkHealth() {
        Promise<String> promiseResult = Promise.promise();
        Try.run(() -> kafkaHealthCheck.getCheckCommand().handle(promiseResult)).onFailure(promiseResult::tryFail);

        String result = promiseResult.future().toCompletionStage().toCompletableFuture().join();
        assertThat(result, is("success"));
    }
}
