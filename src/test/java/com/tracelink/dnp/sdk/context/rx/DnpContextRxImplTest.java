package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(FeatureToggleClient.class)
public class DnpContextRxImplTest extends ContextTestHelper {

    @Before
    public void before() {
        mockStatic(FeatureToggleClient.class);
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(true);
    }

    @Test
    public void testCopyConstructorSuccess() {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        DnpContextRxImpl copy = new DnpContextRxImpl(source, logger);
        assertThat(copy.log(), is(logger));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testCopyConstructorFailure() {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));

        // Overwrite internal variables with null
        List<String> fieldsToNull = Arrays.asList("policyClient", "worldviewClient");
        fieldsToNull.forEach(field -> Whitebox.setInternalState(source, field, (Object) null));

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        try {
            new DnpContextRxImpl(source, logger);
        } catch (IllegalArgumentException ex) {
            assertThat(ex.getMessage(), is("Context missing fields: " + fieldsToNull));
            throw ex;
        }
    }

    @Test
    public void getMpfVersionV2Test() {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertEquals(2, source.getMpfVersion());
    }

    @Test
    public void getMpfVersionV1Test() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertEquals(1, source.getMpfVersion());
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
