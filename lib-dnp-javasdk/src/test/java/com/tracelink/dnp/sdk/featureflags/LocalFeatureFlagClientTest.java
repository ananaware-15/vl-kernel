package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;

public class LocalFeatureFlagClientTest {
    private static final String FLAG = "feature-flag";
    private static final boolean DEFAULT_VAL = false;
    private final FeatureFlagClient featureFlagClient = new LocalFeatureFlagClient();
    private ContextLogger logger;
    private DnpContextRx contextRx;
    private DnpContext context;

    @Before
    public void beforeEach() {
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        contextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(contextRx.log()).thenReturn(logger);
        context = Mockito.mock(DnpContext.class);
        Mockito.when(context.log()).thenReturn(logger);
    }

    @Test
    public void testCheckRx() {
        featureFlagClient.checkRx(FLAG, DEFAULT_VAL, contextRx)
                .test()
                .assertNoErrors()
                .assertValue(DEFAULT_VAL);
        verifyLog(DEFAULT_VAL);
    }

    @Test
    public void testCheck() {
        boolean result = featureFlagClient.check(FLAG, DEFAULT_VAL, contextRx);
        assertThat(result, is(DEFAULT_VAL));
        verifyLog(DEFAULT_VAL);
    }

    @Test
    public void testCheckNonRx() {
        boolean result = featureFlagClient.check(FLAG, DEFAULT_VAL, context);
        assertThat(result, is(DEFAULT_VAL));
        verifyLog(DEFAULT_VAL);
    }

    @Test
    public void testIsExistRx() {
        featureFlagClient.isExistRx(contextRx, FLAG)
                .test()
                .assertNoErrors()
                .assertValue(LocalFeatureFlagClient.IS_EXIST);
        verifyLog(LocalFeatureFlagClient.IS_EXIST);
    }

    @Test
    public void testIsExist() {
        boolean result = featureFlagClient.isExist(contextRx, FLAG);
        assertThat(result, is(LocalFeatureFlagClient.IS_EXIST));
        verifyLog(LocalFeatureFlagClient.IS_EXIST);
    }

    private void verifyLog(boolean valueCheck) {
        ArgumentCaptor<String> logFmt = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).info(logFmt.capture(), logArg0.capture(), logArg1.capture());
        assertThat(logFmt.getValue(), containsString("FeatureToggleClient: running locally"));
        assertThat(logArg0.getValue(), is(valueCheck));
        assertThat(logArg1.getValue(), is(FLAG));
    }
}
