package com.tracelink.dnp.sdk.context.observe.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.observe.ObserveClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.observe.ObserveClientImpl;
import com.tracelink.dnp.sdk.context.observe.ObserveClientImplTest;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Test;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class ObserveClientJsTest {

    @Test
    public void testConstruct() {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(ObserveClientImplTest.class);
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        HeadersInternalRequestHeaderV2 headers = Mockito.mock(HeadersInternalRequestHeaderV2.class);
        TLAuthzTokenClient tokenClient = Mockito.mock(TLAuthzTokenClient.class);
        MessageClientRx messageClient = Mockito.mock(MessageClientRx.class);
        ObserveClient client = new ObserveClientImpl(logger, moduleContext, headers, tokenClient, messageClient);

        PolyglotInterop interop = Mockito.mock(PolyglotInterop.class);
        ObserveClientJs clientJs = new ObserveClientJs(client, interop);
        assertThat(clientJs.businessMetric(), is(notNullValue()));
    }
}
