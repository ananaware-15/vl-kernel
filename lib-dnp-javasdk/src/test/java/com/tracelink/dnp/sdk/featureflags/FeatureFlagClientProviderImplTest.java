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
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.redis.RedisServerForTest;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import redis.clients.jedis.Jedis;

import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.CLIENT_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY_PATH;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

public class FeatureFlagClientProviderImplTest {

    private static final AtomicInteger GET_PROVIDER_COUNT = new AtomicInteger();
    private static final boolean FLAG_EXIST = true;
    private static TLRedisClientConfig redisClientConfig;
    private FeatureFlagClientProvider featureFlagClientProvider;
    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        TestUtils.setupMicrometerMetrics();
        RedisServerForTest.beforeClassUnique();
        var hostAndPort = RedisServerForTest.getRedisServerHostAndPort();
        redisClientConfig = new TLRedisClientConfig()
                .withHost(hostAndPort.getLeft())
                .withPort(hostAndPort.getRight());

        AppConfigClientProvider appConfigClientProvider = Mockito.mock(AppConfigClientProvider.class);
        configureProvider(appConfigClientProvider, AppConfigFeatureFlagClient.class);

        LaunchDarklyClientProvider launchDarklyClientProvider = Mockito.mock(LaunchDarklyClientProvider.class);
        configureProvider(launchDarklyClientProvider, LaunchDarklyFeatureFlagClient.class);

        FeatureFlagClientProviderImpl.setRedisClientConfig(redisClientConfig);
        FeatureFlagClientProviderImpl.setProviderFactory(useAWS -> {
            GET_PROVIDER_COUNT.incrementAndGet();
            return useAWS ? appConfigClientProvider : launchDarklyClientProvider;
        });
    }

    @AfterClass
    public static void afterAll() {
        RedisServerForTest.afterClassUnique();
        TestUtils.closeMicrometerMetrics();
    }

    @Before
    public void beforeEach() {
        featureFlagClientProvider = new FeatureFlagClientProviderImpl();
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(FeatureFlagClientProviderImpl.class));
    }

    @After
    public void afterEach() {
        FeatureFlagClientProviderImpl.reset();
        RedisServerForTest.flushDb();
    }

    @Test
    public void testInitializeLocal() {
        FeatureFlagClientProvider provider = initialize(true, "");
        assertThat(provider, is(instanceOf(LocalClientProvider.class)));
    }

    @Test
    public void testInitializeRemote_NoRedisKey() {
        FeatureFlagClientProvider provider = initialize(false, "");
        assertThat(provider, is(instanceOf(LaunchDarklyClientProvider.class)));
    }

    @Test
    public void testInitializeRemote_BadRedisValue() {
        FeatureFlagClientProvider provider = initialize(false, "foobar");
        assertThat(provider, is(instanceOf(LaunchDarklyClientProvider.class)));
    }

    @Test
    public void testInitializeRemote_RedisFalse() {
        FeatureFlagClientProvider provider = initialize(false, "false");
        assertThat(provider, is(instanceOf(LaunchDarklyClientProvider.class)));
    }

    @Test
    public void testInitializeRemote_RedisTrue() {
        FeatureFlagClientProvider provider = initialize(false, "true");
        assertThat(provider, is(instanceOf(AppConfigClientProvider.class)));
    }

    @Test
    public void testInitializeMultipleTimes() {
        FeatureFlagClientProvider provider = initialize(false, "false");
        assertThat(provider, is(instanceOf(LaunchDarklyClientProvider.class)));

        // Calling initialize again should be ignored
        FeatureFlagClientProvider provider1 = initialize(false, "true");
        assertThat(provider1, is(instanceOf(LaunchDarklyClientProvider.class)));
        assertThat(provider1, is(provider));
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
        initialize(true, "");
        DnpContextRx context = createContextRx();
        featureFlagClientProvider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }

    @Test
    public void testCreateRxSuccessRemote_RedisFalse() {
        initialize(false, "false");
        DnpContextRx context = createContextRx();
        featureFlagClientProvider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LaunchDarklyFeatureFlagClient);
    }

    @Test
    public void testCreateRxSuccessRemote_RedisTrue() {
        initialize(false, "true");
        DnpContextRx context = createContextRx();
        featureFlagClientProvider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }

    @Test
    public void testCreateSuccessLocal() {
        initialize(true, "");
        DnpContext context = createContext();
        featureFlagClientProvider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }

    @Test
    public void testCreateSuccessRemote_RedisFalse() {
        initialize(false, "false");
        DnpContext context = createContext();
        featureFlagClientProvider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LaunchDarklyFeatureFlagClient);
    }

    @Test
    public void testCreateSuccessRemote_RedisTrue() {
        initialize(false, "true");
        DnpContext context = createContext();
        featureFlagClientProvider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }

    private static void configureProvider(FeatureFlagClientProvider provider,
                                          Class<? extends FeatureFlagClient> featureFlagClientClass) {
        FeatureFlagClient client = Mockito.mock(featureFlagClientClass);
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

    private FeatureFlagClientProvider initialize(boolean isLocal, String redisKeyValue) {
        System.setProperty("local", String.valueOf(isLocal));
        if (StringUtils.isNotEmpty(redisKeyValue)) {
            try (Jedis jedis = new Jedis(redisClientConfig.getHost(), redisClientConfig.getPort())) {
                jedis.set(FeatureFlagClientProviderImpl.USE_AWS_APP_CONFIG_REDIS_KEY, redisKeyValue);
            }
        }

        FeatureFlagClientProviderImpl.initialize(logger).test().awaitCount(1).assertNoErrors();
        return FeatureFlagClientProviderImpl.getProvider();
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
