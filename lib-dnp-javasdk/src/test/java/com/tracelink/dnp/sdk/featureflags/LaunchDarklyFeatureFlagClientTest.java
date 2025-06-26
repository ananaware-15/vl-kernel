package com.tracelink.dnp.sdk.featureflags;

import com.launchdarkly.sdk.LDUser;
import com.launchdarkly.sdk.server.LDClient;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest(LDClient.class)
public class LaunchDarklyFeatureFlagClientTest {

    private static final String KEY = "feature-flag";
    private static final boolean DEFAULT_VAL = true;
    private static final String OWNER_ID = uuid();
    private LDClient ldClient;
    private FeatureFlagClient featureFlagClient;
    private DnpContextRx contextRx;
    private DnpContext context;

    @Before
    public void beforeEach() {
        ldClient = PowerMockito.mock(LDClient.class);
        Mockito.when(ldClient.boolVariation(anyString(), any(), anyBoolean())).thenAnswer(inv -> {
            String key = inv.getArgument(0);
            assertThat(key, is(KEY));
            LDUser user = inv.getArgument(1);
            assertThat(user.getKey(), is(OWNER_ID));
            assertThat(user.getName(), is(OWNER_ID));
            boolean value = inv.getArgument(2);
            assertThat(value, is(DEFAULT_VAL));
            return !value;
        });
        Mockito.when(ldClient.isFlagKnown(anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(0);
            assertThat(key, is(KEY));
            return DEFAULT_VAL;
        });

        featureFlagClient = new LaunchDarklyFeatureFlagClient("sdk-key", "client-key", (key, cfg) -> ldClient);

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.ownerId()).thenReturn(OWNER_ID);
        Headers headers = Mockito.mock(Headers.class);
        Mockito.when(headers.event()).thenReturn(eventHeaders);

        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        contextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(contextRx.log()).thenReturn(logger);
        Mockito.when(contextRx.headers()).thenReturn(headers);

        context = Mockito.mock(DnpContext.class);
        Mockito.when(context.log()).thenReturn(logger);
        Mockito.when(context.headers()).thenReturn(headers);
    }

    @Test
    public void testCheckRx() {
        featureFlagClient.checkRx(KEY, DEFAULT_VAL, contextRx)
                .test()
                .assertNoErrors()
                .assertValue(!DEFAULT_VAL);
    }

    @Test
    public void testCheck() {
        boolean result = featureFlagClient.check(KEY, DEFAULT_VAL, contextRx);
        assertThat(result, is(!DEFAULT_VAL));
    }

    @Test
    public void testCheckNonRx() {
        boolean result = featureFlagClient.check(KEY, DEFAULT_VAL, context);
        assertThat(result, is(!DEFAULT_VAL));
    }

    @Test
    public void testCheckJs() {
        DnpContextJs contextJs = Mockito.mock(DnpContextJs.class);
        Mockito.when(contextJs.contextRx()).thenReturn(contextRx);

        boolean result = ((LaunchDarklyFeatureFlagClient) featureFlagClient).check(KEY, DEFAULT_VAL, contextJs);
        assertThat(result, is(!DEFAULT_VAL));
    }

    @Test
    public void testIsExistRx() {
        featureFlagClient.isExistRx(contextRx, KEY)
                .test()
                .assertNoErrors()
                .assertValue(DEFAULT_VAL);
    }

    @Test
    public void testIsExist() {
        boolean result = featureFlagClient.isExist(contextRx, KEY);
        assertThat(result, is(DEFAULT_VAL));
    }

    @Test
    public void testIsExistJs() {
        DnpContextJs contextJs = Mockito.mock(DnpContextJs.class);
        Mockito.when(contextJs.contextRx()).thenReturn(contextRx);

        boolean result = ((LaunchDarklyFeatureFlagClient) featureFlagClient).isExist(contextJs, KEY);
        assertThat(result, is(DEFAULT_VAL));
    }
}
