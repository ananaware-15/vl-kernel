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
import io.reactivex.Single;
import io.vertx.core.Promise;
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

import java.io.IOException;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({DefaultMetricRegistry.class, TLRedisClientRegistry.class})
public class RedisHealthCheckTest {

    private static final ContextLogger LOGGER = UnitTestUtils.createUnitTestLogger(RedisHealthCheckTest.class);
    private static final String PING_RESP = "PONG";
    private static Vertx vertx;
    private TLRedisClient redisClient;
    private RedisHealthCheck redisHealthCheck;

    @BeforeClass
    public static void beforeAll() {
        vertx = Vertx.vertx();
        VertxUtils.getInstance().init(vertx);
    }

    @Before
    public void beforeEach() throws IOException {
        MetricTestUtils.setupRegistry();

        redisClient = PowerMockito.mock(TLRedisClient.class);
        TLRedisClientProvider clientProvider = PowerMockito.mock(TLRedisClientProvider.class);
        PowerMockito.when(clientProvider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(redisClient));

        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        PowerMockito.when(TLRedisClientRegistry.getProvider()).thenReturn(clientProvider);

        redisHealthCheck = new RedisHealthCheck(vertx, LOGGER);
    }

    @Test
    public void testHealthy() {
        // Set PING for success
        setupPingMock(true);

        checkHealth(redisHealthCheck);

        // Sleep a second and check again
        TestUtils.sleep(1000);
        checkHealth(redisHealthCheck);
    }

    @Test
    public void testUnhealthy() {
        // Set PING for success
        setupPingMock(true);

        checkHealth(redisHealthCheck);

        // Set PING for failure
        setupPingMock(false);

        // Sleep a second and try again
        TestUtils.sleep(1000);
        try {
            checkHealth(redisHealthCheck);
            fail("Health check should have failed");
        } catch (Exception ex) {
            // Success
        }
    }

    private void setupPingMock(boolean success) {
        var stubbing = PowerMockito.when(redisClient.rxPing(any(ContextLogger.class)));
        if (success) {
            stubbing.thenReturn(Single.just(PING_RESP));
        } else {
            stubbing.thenReturn(Single.error(new RuntimeException("Expected error")));
        }
    }

    private void checkHealth(RedisHealthCheck redisHealthCheck) {
        Promise<String> promiseResult = Promise.promise();
        Try.run(() -> redisHealthCheck.getCheckCommand().handle(promiseResult)).onFailure(promiseResult::tryFail);

        String result = promiseResult.future().toCompletionStage().toCompletableFuture().join();
        assertThat(result, is(PING_RESP));
    }
}
