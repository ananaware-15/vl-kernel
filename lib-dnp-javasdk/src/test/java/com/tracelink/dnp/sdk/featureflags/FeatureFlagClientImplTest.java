package com.tracelink.dnp.sdk.featureflags;

import com.launchdarkly.sdk.LDUser;
import com.launchdarkly.sdk.server.LDClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.testutils.UnitTestUtils;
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
public class FeatureFlagClientImplTest {
    private static final String KEY = "feature-flag";
    private static final boolean DEFAULT_VAL = true;
    private static final String OWNER_ID = uuid();

    @Test
    public void testGetSetInstance() {
        var client = new FeatureFlagClientImpl("sdk-key", "client-key");
        FeatureFlagClientImpl.setInstance(client);
        var instance = FeatureFlagClientImpl.getInstance();
        assertThat(instance, is(client));
    }

    @Test
    public void testCheck() {
        LDClient ldClient = PowerMockito.mock(LDClient.class);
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

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.ownerId()).thenReturn(OWNER_ID);
        Headers headers = Mockito.mock(Headers.class);
        Mockito.when(headers.event()).thenReturn(eventHeaders);

        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        DnpContextRx contextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(contextRx.log()).thenReturn(logger);
        Mockito.when(contextRx.headers()).thenReturn(headers);

        DnpContextJs contextJs = Mockito.mock(DnpContextJs.class);
        Mockito.when(contextJs.contextRx()).thenReturn(contextRx);

        var client = new FeatureFlagClientImpl("sdk-key", "client-key", (key, cfg) -> ldClient);
        boolean result = client.check(KEY, DEFAULT_VAL, contextJs);
        assertThat(result, is(!DEFAULT_VAL));
    }
}
