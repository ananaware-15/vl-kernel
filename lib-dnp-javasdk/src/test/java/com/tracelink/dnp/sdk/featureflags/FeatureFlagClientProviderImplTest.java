package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;

public class FeatureFlagClientProviderImplTest {

    private static final boolean FLAG_EXIST = true;
    private FeatureFlagClientProvider featureFlagClientProvider;
    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        TestUtils.setupMicrometerMetrics();

        AppConfigClientProvider appConfigClientProvider = Mockito.mock(AppConfigClientProvider.class);
        configureProvider(appConfigClientProvider);
    }

    @AfterClass
    public static void afterAll() {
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
    }

    @Test
    public void testInitializeLocal() {
        FeatureFlagClientProvider provider = initialize(true);
        assertThat(provider, is(instanceOf(LocalClientProvider.class)));
    }

    @Test
    public void testInitializeRemote() {
        FeatureFlagClientProvider provider = initialize(false);
        assertThat(provider, is(instanceOf(AppConfigClientProvider.class)));
    }

    @Test
    public void testInitializeMultipleTimes() {
        FeatureFlagClientProvider provider = initialize(false);
        assertThat(provider, is(instanceOf(AppConfigClientProvider.class)));

        // Calling initialize again should be ignored
        FeatureFlagClientProvider provider1 = initialize(false);
        assertThat(provider1, is(instanceOf(AppConfigClientProvider.class)));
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
        initialize(true);
        DnpContextRx context = createContextRx();
        featureFlagClientProvider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }

    @Test
    public void testCreateRxSuccessRemote() {
        initialize(false);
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
    public void testCreateSuccessRemote() {
        initialize(false);
        DnpContext context = createContext();
        featureFlagClientProvider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }

    private static void configureProvider(FeatureFlagClientProvider provider) {
        FeatureFlagClient client = Mockito.mock((Class<? extends FeatureFlagClient>) AppConfigFeatureFlagClient.class);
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

    private FeatureFlagClientProvider initialize(boolean isLocal) {
        System.setProperty("local", String.valueOf(isLocal));
        FeatureFlagClientProviderImpl.initialize(logger).test().awaitCount(1).assertNoErrors();
        return FeatureFlagClientProviderImpl.getProvider();
    }

    private DnpContextRx createContextRx() {
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.ownerId()).thenReturn(uuid());
        Headers headers = Mockito.mock(Headers.class);
        Mockito.when(headers.event()).thenReturn(eventHeaders);

        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        DnpContextRx contextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(contextRx.log()).thenReturn(logger);
        Mockito.when(contextRx.headers()).thenReturn(headers);
        return contextRx;
    }

    private DnpContext createContext() {
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.ownerId()).thenReturn(uuid());
        Headers headers = Mockito.mock(Headers.class);
        Mockito.when(headers.event()).thenReturn(eventHeaders);

        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        DnpContext context = Mockito.mock(DnpContext.class);
        Mockito.when(context.log()).thenReturn(logger);
        Mockito.when(context.headers()).thenReturn(headers);
        return context;
    }
}
