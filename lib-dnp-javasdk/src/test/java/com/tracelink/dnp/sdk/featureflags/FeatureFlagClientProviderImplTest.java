package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.redis.RedisServerForTest;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import redis.clients.jedis.Jedis;

import java.util.Objects;

import static com.tracelink.dnp.sdk.featureflags.FeatureFlagClientProviderImpl.USE_AWS_APP_CONFIG_DEFAULT;
import static com.tracelink.dnp.sdk.featureflags.FeatureFlagClientProviderImpl.USE_AWS_APP_CONFIG_REDIS_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.CLIENT_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY_PATH;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.eq;

public class FeatureFlagClientProviderImplTest {

    private static TLRedisClientConfig redisClientConfig;
    private FeatureFlagClientProvider featureFlagClientProvider;
    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        RedisServerForTest.beforeClassUnique();
        var hostAndPort = RedisServerForTest.getRedisServerHostAndPort();
        redisClientConfig = new TLRedisClientConfig()
                .withHost(hostAndPort.getLeft())
                .withPort(hostAndPort.getRight());
        FeatureFlagClientProviderImpl.setRedisClientConfig(redisClientConfig);
    }

    @AfterClass
    public static void afterAll() {
        RedisServerForTest.afterClassUnique();
    }

    @Before
    public void beforeEach() {
        featureFlagClientProvider = new FeatureFlagClientProviderImpl();
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
    }

    @After
    public void afterEach() {
        FeatureFlagClientProviderImpl.reset();
        try (Jedis jedis = new Jedis(redisClientConfig.getHost(), redisClientConfig.getPort())) {
            jedis.flushAll();
        }
    }

    @Test
    public void testInitializeLocal() {
        FeatureFlagClientProvider provider = initialize(true);
        assertThat(provider, is(instanceOf(LocalClientProvider.class)));
    }

    @Test
    public void testInitializeLaunchDarkly() {
        FeatureFlagClientProvider provider = initialize(false, "false");
        assertThat(provider, is(instanceOf(LaunchDarklyClientProvider.class)));
    }

    @Test
    public void testInitializeAWS() {
        FeatureFlagClientProvider provider = initialize(false, "true");
        assertThat(provider, is(instanceOf(AppConfigClientProvider.class)));
    }

    @Test
    public void testInitializeMultipleTimes() {
        FeatureFlagClientProvider provider = initialize(true);
        assertThat(provider, is(instanceOf(LocalClientProvider.class)));

        // Calling initialize again should be ignored
        FeatureFlagClientProvider provider1 = initialize(false);
        assertThat(provider1, is(instanceOf(LocalClientProvider.class)));
        assertThat(provider1, is(provider));
    }

    @Test
    public void testInitializeNoRedisKey() {
        FeatureFlagClientProvider provider = initialize(false, null);
        assertThat(provider, is(instanceOf(LaunchDarklyClientProvider.class)));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).info(logMsg.capture(), logArg0.capture(), logArg1.capture());
        assertThat(logMsg.getValue(), is("FeatureFlagClientProvider Redis key [{}] not found, falling back to default [{}]"));
        assertThat(logArg0.getValue(), is(USE_AWS_APP_CONFIG_REDIS_KEY));
        assertThat(logArg1.getValue(), is(USE_AWS_APP_CONFIG_DEFAULT));
    }

    @Test
    public void testInitializeInvalidRedisValue() {
        FeatureFlagClientProvider provider = initialize(false, "foobar");
        assertThat(provider, is(instanceOf(LaunchDarklyClientProvider.class)));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger).warn(logMsg.capture(), logEx.capture());

        String msg = String.format("FeatureFlagClientProvider failed to read Redis key [%s], "
                        + "falling back to default [%s]",
                USE_AWS_APP_CONFIG_REDIS_KEY, USE_AWS_APP_CONFIG_DEFAULT);
        assertThat(logMsg.getValue(), is(msg));
        assertThat(logEx.getValue(), is(instanceOf(IllegalArgumentException.class)));
    }

    @Test(expected = IllegalStateException.class)
    public void testCreateRxFailure() {
        // Try to create without first initializing
        DnpContextRx context = createContextRx();
        featureFlagClientProvider.createRx(context);
    }

    @Test(expected = IllegalStateException.class)
    public void testCreateFailure() {
        // Try to create without first initializing
        DnpContext context = createContext();
        featureFlagClientProvider.create(context);
    }

    @Test
    public void testCreateRxSuccessLocal() {
        initialize(true);
        DnpContextRx context = createContextRx();
        featureFlagClientProvider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }

    @Test
    public void testCreateRxSuccessLD() {
        initialize(false);
        DnpContextRx context = createContextRx();
        featureFlagClientProvider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LaunchDarklyFeatureFlagClient);
    }

    @Test
    public void testCreateRxSuccessAWS() {
        initialize(false, "true");
        DnpContextRx context = createContextRx();
        featureFlagClientProvider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }

    @Test
    public void testCreateSuccessLocal() {
        initialize(true);
        DnpContext context = createContext();
        featureFlagClientProvider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }

    @Test
    public void testCreateSuccessLD() {
        initialize(false);
        DnpContext context = createContext();
        featureFlagClientProvider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LaunchDarklyFeatureFlagClient);
    }

    @Test
    public void testCreateSuccessAWS() {
        initialize(false, "true");
        DnpContext context = createContext();
        featureFlagClientProvider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }

    private FeatureFlagClientProvider initialize(boolean isLocal) {
        return initialize(isLocal, null);
    }

    private FeatureFlagClientProvider initialize(boolean isLocal, String redisKeyValue) {
        System.setProperty("local", String.valueOf(isLocal));
        if (Objects.nonNull(redisKeyValue)) {
            setRedisKey(redisKeyValue);
        }
        FeatureFlagClientProviderImpl.initialize(logger).test().awaitCount(1).assertNoErrors();
        return FeatureFlagClientProviderImpl.getProvider();
    }

    private void setRedisKey(String redisKeyValue) {
        try (Jedis jedis = new Jedis(redisClientConfig.getHost(), redisClientConfig.getPort())) {
            jedis.set(USE_AWS_APP_CONFIG_REDIS_KEY, redisKeyValue);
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

        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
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

        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        DnpContext context = Mockito.mock(DnpContext.class);
        Mockito.when(context.log()).thenReturn(logger);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.secret()).thenReturn(secret);
        return context;
    }
}
