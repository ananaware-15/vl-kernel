package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import org.junit.Before;
import org.junit.Test;
import org.powermock.reflect.Whitebox;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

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

        EventClientRx eventClientRx = Whitebox.getInternalState(copy.transport().events(), EventClientRx.class);
        ContextLogger eventLogger =
                Whitebox.getInternalState(eventClientRx, ContextLogger.class, EventClientBase.class);
        assertThat(eventLogger, is(logger));

        MessageClientRx messageClient = Whitebox.getInternalState(copy.transport().messages(), MessageClientRx.class);
        ContextLogger messageLogger =
                Whitebox.getInternalState(messageClient, ContextLogger.class, MessageClientBase.class);
        assertThat(messageLogger, is(logger));
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
