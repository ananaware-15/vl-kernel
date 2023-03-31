package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import io.micrometer.core.instrument.Timer;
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

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpContextRxImplTest extends ContextTestHelper {

    @Before
    public void before() throws Exception {
        super.beforeEach();
        mockFeatureToggleClient();
    }

    @Test
    public void testCopyConstructorSuccess() {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        Timer.Sample sample = Timer.start();
        DnpContextRxImpl copy = new DnpContextRxImpl(source, logger, sample);
        assertThat(copy.log(), is(logger));

        EventClientRx eventClient = copy.transport().events();
        ContextLogger eventLogger =
                Whitebox.getInternalState(eventClient, ContextLogger.class, EventClientBase.class);
        assertThat(eventLogger, is(logger));

        HeadersInternalRequestHeaderV2 headers =
                Whitebox.getInternalState(eventClient, HeadersInternalRequestHeaderV2.class, EventClientBase.class);
        assertThat(headers.getLicensePlate(), is(logger.getLicensePlate()));

        MessageClientRx messageClient = copy.transport().messages();
        ContextLogger messageLogger =
                Whitebox.getInternalState(messageClient, ContextLogger.class, MessageClientBase.class);
        assertThat(messageLogger, is(logger));

        headers = Whitebox.getInternalState(messageClient, HeadersInternalRequestHeaderV2.class, MessageClientBase.class);
        assertThat(headers.getLicensePlate(), is(logger.getLicensePlate()));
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
        Timer.Sample sample = Timer.start();
        try {
            new DnpContextRxImpl(source, logger, sample);
        } catch (IllegalArgumentException ex) {
            assertThat(ex.getMessage(), is("Context missing fields: " + fieldsToNull));
            throw ex;
        }
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
