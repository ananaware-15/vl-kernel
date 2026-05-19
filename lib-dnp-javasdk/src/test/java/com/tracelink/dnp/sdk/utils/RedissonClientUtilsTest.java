package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.redis.RedisServerForTest;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.redisson.api.RedissonClient;
import uk.org.webcompere.systemstubs.environment.EnvironmentVariables;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

public class RedissonClientUtilsTest {
    private final EnvironmentVariables environmentVariables = new EnvironmentVariables();
    private final ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

    @BeforeClass
    public static void beforeAll() {
        RedisServerForTest.beforeClassUnique();
    }

    @AfterClass
    public static void afterAll() {
        RedisServerForTest.afterClassUnique();
    }

    @Test
    public void testGetRedissonClientFromProxyWithMetrics() throws Exception {
        environmentVariables.set("REDIS_METRICS_ENABLE", String.valueOf(true)).execute(() -> {
            var hostAndPort = RedisServerForTest.getRedisServerHostAndPort();
            String host = hostAndPort.getLeft();
            int port = hostAndPort.getRight();

            TLRedisClientConfig tlRedisClientConfig = new TLRedisClientConfig().withHost(host).withPort(port);
            RedissonClient redissonClient = RedissonClientRegistry.getProvider().getBlockingClient(tlRedisClientConfig).blockingGet();
            RedissonClient unwrappedClient = RedissonClientUtils.getRedissonClientFromProxy(redissonClient, logger);
            assertThat(unwrappedClient, is(not(redissonClient)));

            Mockito.verify(logger, Mockito.never()).warn(Mockito.anyString(), Mockito.any(Exception.class));
        });
    }

    @Test
    public void testGetRedissonClientFromProxyWithoutMetrics() throws Exception {
        environmentVariables.set("REDIS_METRICS_ENABLE", String.valueOf(false)).execute(() -> {
            var hostAndPort = RedisServerForTest.getRedisServerHostAndPort();
            String host = hostAndPort.getLeft();
            int port = hostAndPort.getRight();

            TLRedisClientConfig tlRedisClientConfig = new TLRedisClientConfig().withHost(host).withPort(port);
            RedissonClient redissonClient = RedissonClientRegistry.getProvider().getBlockingClient(tlRedisClientConfig).blockingGet();
            RedissonClient unwrappedClient = RedissonClientUtils.getRedissonClientFromProxy(redissonClient, logger);
            assertThat(unwrappedClient, is(not(redissonClient)));

            Mockito.verify(logger, Mockito.never()).warn(Mockito.anyString(), Mockito.any(Exception.class));
        });
    }
}
