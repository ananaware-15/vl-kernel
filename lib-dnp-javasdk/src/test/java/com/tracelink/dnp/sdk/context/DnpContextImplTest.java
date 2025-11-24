package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Arrays;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpContextImplTest extends ContextTestHelper {

    @Before
    public void before() {
        mockStatic(FeatureToggleClient.class);
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(true);
    }

    @Test
    public void testCopyConstructorSuccess() {
        DnpContextBuilder builder = createBuilder();
        DnpContextImpl source = (DnpContextImpl) builder.buildNonRx().blockingGet();
        assertThat(source, is(notNullValue()));

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        DnpContextImpl copy = new DnpContextImpl(source, logger);
        assertThat(copy.log(), is(logger));

        ContextLogger eventLogger =
                Whitebox.getInternalState(copy.transport().events(), ContextLogger.class, EventClientBase.class);
        assertThat(eventLogger, is(logger));

        ContextLogger messageLogger =
                Whitebox.getInternalState(copy.transport().messages(), ContextLogger.class, MessageClientBase.class);
        assertThat(messageLogger, is(logger));

        MetricRegistry metricRegistry =
                Whitebox.getInternalState(copy.transport().messages(), MetricRegistry.class, MessageClientBase.class);
        assertNotNull(metricRegistry);

        TLContext context =
                Whitebox.getInternalState(copy.transport().messages(), TLContext.class, MessageClientBase.class);
        assertNotNull(context);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testCopyConstructorFailure() {
        DnpContextBuilder builder = createBuilder();
        DnpContextImpl source = (DnpContextImpl) builder.buildNonRx().blockingGet();
        assertThat(source, is(notNullValue()));

        // Overwrite internal variables with null
        List<String> fieldsToNull = Arrays.asList("policyClient", "worldviewClient");
        fieldsToNull.forEach(field -> Whitebox.setInternalState(source, field, (Object) null));

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        try {
            new DnpContextImpl(source, logger);
        } catch (IllegalArgumentException ex) {
            assertThat(ex.getMessage(), is("Context missing fields: " + fieldsToNull));
            throw ex;
        }
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX));
    }
}
