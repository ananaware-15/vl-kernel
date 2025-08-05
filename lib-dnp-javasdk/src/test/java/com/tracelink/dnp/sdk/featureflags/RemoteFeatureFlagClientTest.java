package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.redis.RedisServerForTest;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.impl.VertxThread;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import redis.clients.jedis.Jedis;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.CLIENT_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY_PATH;
import static com.tracelink.dnp.sdk.featureflags.RemoteFeatureFlagClient.USE_AWS_APP_CONFIG_DEFAULT;
import static com.tracelink.dnp.sdk.featureflags.RemoteFeatureFlagClient.USE_AWS_APP_CONFIG_REDIS_KEY;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

public class RemoteFeatureFlagClientTest {
    private static final String FLAG = "feature-flag";
    private static final boolean DEFAULT_VAL = true;
    private static final boolean FLAG_EXIST = true;

    private static TLRedisClientConfig redisClientConfig;
    private final AtomicReference<Boolean> getAwsProvider = new AtomicReference<>();
    private final AtomicInteger getProviderCount = new AtomicInteger();
    private FeatureFlagClient featureFlagClient;
    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        System.setProperty("local", "false");
        RedisServerForTest.beforeClassUnique();
        var hostAndPort = RedisServerForTest.getRedisServerHostAndPort();
        redisClientConfig = new TLRedisClientConfig()
                .withHost(hostAndPort.getLeft())
                .withPort(hostAndPort.getRight());
    }

    @AfterClass
    public static void afterAll() {
        RedisServerForTest.afterClassUnique();
    }

    @Before
    public void beforeEach() {
        getAwsProvider.set(null);
        getProviderCount.set(0);

        AppConfigClientProvider appConfigClientProvider = Mockito.mock(AppConfigClientProvider.class);
        configureProvider(appConfigClientProvider);

        LaunchDarklyClientProvider launchDarklyClientProvider = Mockito.mock(LaunchDarklyClientProvider.class);
        configureProvider(launchDarklyClientProvider);

        featureFlagClient = new RemoteFeatureFlagClient(redisClientConfig, useAWS -> {
            getAwsProvider.set(useAWS);
            getProviderCount.incrementAndGet();
            return useAWS ? appConfigClientProvider : launchDarklyClientProvider;
        });
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
    }

    @After
    public void afterEach() {
        RedisServerForTest.flushDb();
        RemoteFeatureFlagClient.reset();
    }

    /**
     * If the Redis key is missing verify the LaunchDarkly provider is used.
     */
    @Test
    public void testCheckRxSuccess_NoRedisKey() {
        initialize(null);
        DnpContextRx context = createContextRx();

        featureFlagClient.checkRx(FLAG, DEFAULT_VAL, context)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(!DEFAULT_VAL);

        assertThat(getAwsProvider.get(), is(false));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).info(logMsg.capture(), logArg0.capture(), logArg1.capture());
        assertThat(logMsg.getValue(), is("FeatureFlagClientProvider Redis key [{}] not found, falling back to default [{}]"));
        assertThat(logArg0.getValue(), is(USE_AWS_APP_CONFIG_REDIS_KEY));
        assertThat(logArg1.getValue(), is(USE_AWS_APP_CONFIG_DEFAULT));
    }

    /**
     * If the Redis key is a non-boolean value verify the LaunchDarkly provider is used.
     */
    @Test
    public void testCheckRxSuccess_BadRedisValue() {
        initialize("foobar");
        DnpContextRx context = createContextRx();

        featureFlagClient.checkRx(FLAG, DEFAULT_VAL, context)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(!DEFAULT_VAL);

        assertThat(getAwsProvider.get(), is(false));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger).warn(logMsg.capture(), logEx.capture());
        String expected = String.format("FeatureFlagClientProvider failed to read Redis key [%s], "
                        + "falling back to default [%s]",
                USE_AWS_APP_CONFIG_REDIS_KEY, USE_AWS_APP_CONFIG_DEFAULT);
        assertThat(logMsg.getValue(), is(expected));
        assertThat(logEx.getValue(), is(instanceOf(IllegalArgumentException.class)));
    }

    /**
     * Verify the LaunchDarkly provider is used.
     */
    @Test
    public void testCheckRxSuccess_LaunchDarkly() {
        initialize("false");
        DnpContextRx context = createContextRx();

        featureFlagClient.checkRx(FLAG, DEFAULT_VAL, context)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(!DEFAULT_VAL);

        assertThat(getAwsProvider.get(), is(false));
    }

    /**
     * Verify AWS provider is created.
     */
    @Test
    public void testCheckRxSuccess_AWS() {
        initialize("true");
        DnpContextRx context = createContextRx();

        featureFlagClient.checkRx(FLAG, DEFAULT_VAL, context)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(!DEFAULT_VAL);

        assertThat(getAwsProvider.get(), is(true));
    }

    /**
     * Verify provider is created once and cached.
     */
    @Test
    public void testCheckRxSuccess_MultipleCalls() {
        initialize("true");
        DnpContextRx context = createContextRx();

        featureFlagClient.checkRx(FLAG, DEFAULT_VAL, context)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(!DEFAULT_VAL);

        featureFlagClient.checkRx(FLAG, DEFAULT_VAL, context)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(!DEFAULT_VAL);

        assertThat(getAwsProvider.get(), is(true));
        assertThat(getProviderCount.get(), is(1));
    }

    @SuppressWarnings("InstantiatingAThreadWithDefaultRunMethod")
    @Test
    public void testCheckRxFailure_WouldBlock() {
        initialize("true");
        DnpContextRx context = createContextRx();

        CountDownLatch latch = new CountDownLatch(1);
        new VertxThread(() -> {
            try {
                featureFlagClient.checkRx(FLAG, DEFAULT_VAL, context)
                        .test()
                        .awaitCount(1);
                fail("checkRx should have thrown an exception");
            } catch (Exception ex) {
                ex.printStackTrace();
                assertThat(ex, is(instanceOf(RuntimeException.class)));
                assertThat(ex.getMessage(), is("Failed to create FeatureFlagClient"));
                assertThat(ex.getCause(), is(notNullValue()));
                assertThat(ex.getCause().getMessage(), containsString("Operation would block "));
            }

            latch.countDown();
        }, "vert.x-eventloop-thread-5", false, 5, TimeUnit.SECONDS).start();

        boolean wait = Try.of(() -> latch.await(5, TimeUnit.SECONDS)).get();
        assertThat(wait, is(true));
    }

    @Test
    public void testCheckSuccess() {
        initialize("true");
        DnpContextRx context = createContextRx();

        boolean result = featureFlagClient.check(FLAG, DEFAULT_VAL, context);
        assertThat(result, is(!DEFAULT_VAL));
    }

    @Test
    public void testCheckNonRxSuccess() {
        initialize("false");
        DnpContext context = createContext();

        boolean result = featureFlagClient.check(FLAG, DEFAULT_VAL, context);
        assertThat(result, is(!DEFAULT_VAL));
    }

    @Test
    public void testIsExistRxSuccess() {
        initialize("true");
        DnpContextRx context = createContextRx();

        featureFlagClient.isExistRx(context, FLAG)
                .test()
                .assertNoErrors()
                .assertValue(FLAG_EXIST);
    }

    @Test
    public void testIsExistSuccess() {
        initialize("false");
        DnpContextRx context = createContextRx();

        boolean exist = featureFlagClient.isExist(context, FLAG);
        assertThat(exist, is(FLAG_EXIST));
    }

    private void configureProvider(FeatureFlagClientProvider provider) {
        FeatureFlagClient client = Mockito.mock(FeatureFlagClient.class);
        Mockito.when(client.checkRx(anyString(), anyBoolean(), any())).thenAnswer(inv -> {
            boolean val = inv.getArgument(1);
            return Single.just(!val);
        });
        Mockito.when(client.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenAnswer(inv -> {
            boolean val = inv.getArgument(1);
            return !val;
        });
        Mockito.when(client.check(anyString(), anyBoolean(), any(DnpContext.class))).thenAnswer(inv -> {
            boolean val = inv.getArgument(1);
            return !val;
        });
        Mockito.when(client.isExistRx(any(), anyString())).thenReturn(Single.just(FLAG_EXIST));
        Mockito.when(client.isExist(any(), anyString())).thenReturn(FLAG_EXIST);

        Mockito.when(provider.createRx(any())).thenReturn(Single.just(client));
        Mockito.when(provider.create(any())).thenReturn(Try.success(client));
    }

    private void initialize(String redisKeyValue) {
        if (Objects.nonNull(redisKeyValue)) {
            setRedisKey(redisKeyValue);
        }
    }

    private void setRedisKey(String redisKeyValue) {
        try (Jedis jedis = new Jedis(redisClientConfig.getHost(), redisClientConfig.getPort())) {
            jedis.set(RemoteFeatureFlagClient.USE_AWS_APP_CONFIG_REDIS_KEY, redisKeyValue);
        }
    }

    private DnpContextRx createContextRx() {
        SecretClientRx secret = Mockito.mock(SecretClientRx.class);
        Mockito.when(secret.getGlobalSecret(eq(LD_KEY_PATH), eq(LD_KEY))).thenReturn(Single.just(LD_KEY));
        Mockito.when(secret.getGlobalSecret(eq(LD_KEY_PATH), eq(CLIENT_KEY))).thenReturn(Single.just(CLIENT_KEY));

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.ownerId()).thenReturn(uuid());
        Headers headers = Mockito.mock(Headers.class);
        Mockito.when(headers.event()).thenReturn(eventHeaders);

        DnpContextRx contextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(contextRx.log()).thenReturn(logger);
        Mockito.when(contextRx.headers()).thenReturn(headers);
        Mockito.when(contextRx.secret()).thenReturn(secret);
        return contextRx;
    }

    private DnpContext createContext() {
        SecretClient secret = Mockito.mock(SecretClient.class);
        Mockito.when(secret.getGlobalSecret(eq(LD_KEY_PATH), eq(LD_KEY))).thenReturn(Try.success(LD_KEY));
        Mockito.when(secret.getGlobalSecret(eq(LD_KEY_PATH), eq(CLIENT_KEY))).thenReturn(Try.success(CLIENT_KEY));

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.ownerId()).thenReturn(uuid());
        Headers headers = Mockito.mock(Headers.class);
        Mockito.when(headers.event()).thenReturn(eventHeaders);

        DnpContext context = Mockito.mock(DnpContext.class);
        Mockito.when(context.log()).thenReturn(logger);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.secret()).thenReturn(secret);
        return context;
    }
}
