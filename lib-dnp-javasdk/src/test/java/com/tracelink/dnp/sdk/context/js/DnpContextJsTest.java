package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Before;
import org.junit.Test;
import org.powermock.reflect.Whitebox;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class DnpContextJsTest extends ContextTestHelper {

    @Before
    public void before() throws Exception {
        super.beforeEach();
        mockFeatureToggleClient();
    }

    @Test
    public void testCopyConstructorSuccess() {
        DnpContextBuilder builder = createBuilder();
        DnpContextRx delegate = (DnpContextRx) builder.buildRx().blockingGet();
        DnpContextJs source = new DnpContextJs(delegate, moduleContext);

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        DnpContextJs copy = new DnpContextJs(source, logger);
        assertThat(copy.log(), is(logger));

        EventClientRx eventClient = Whitebox.getInternalState(copy.transport().events(), EventClientRx.class);
        ContextLogger eventLogger =
                Whitebox.getInternalState(eventClient, ContextLogger.class, EventClientBase.class);
        assertThat(eventLogger, is(logger));

        HeadersInternalRequestHeaderV2 headers =
                Whitebox.getInternalState(eventClient, HeadersInternalRequestHeaderV2.class, EventClientBase.class);
        assertThat(headers.getLicensePlate(), is(logger.getLicensePlate()));

        MessageClientRx messageClient = Whitebox.getInternalState(copy.transport().messages(), MessageClientRx.class);
        ContextLogger messageLogger =
                Whitebox.getInternalState(messageClient, ContextLogger.class, MessageClientBase.class);
        assertThat(messageLogger, is(logger));

        headers = Whitebox.getInternalState(messageClient, HeadersInternalRequestHeaderV2.class, MessageClientBase.class);
        assertThat(headers.getLicensePlate(), is(logger.getLicensePlate()));
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
