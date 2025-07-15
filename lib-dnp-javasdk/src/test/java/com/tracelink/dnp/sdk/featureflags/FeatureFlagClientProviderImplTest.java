package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.CLIENT_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY_PATH;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.eq;

public class FeatureFlagClientProviderImplTest {

    private FeatureFlagClientProvider featureFlagClientProvider;

    @Before
    public void beforeEach() {
        featureFlagClientProvider = new FeatureFlagClientProviderImpl();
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
    public void testInitializeLaunchDarkly() {
        FeatureFlagClientProvider provider = initialize(false);
        assertThat(provider, is(instanceOf(LaunchDarklyClientProvider.class)));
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

    private FeatureFlagClientProvider initialize(boolean isLocal) {
        System.setProperty("local", String.valueOf(isLocal));
        FeatureFlagClientProviderImpl.initialize().test().assertNoErrors();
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
