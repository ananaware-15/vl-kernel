package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import org.apache.commons.lang3.StringUtils;
import org.junit.Test;
import org.powermock.api.mockito.PowerMockito;

import static org.junit.Assert.assertTrue;

public class TLAuthzTokenFactoryTest {
    @Test
    public void getTokenClient_local() {
        ContextLogger logger = PowerMockito.mock(ContextLogger.class);
        DnpContextBuilder builder = PowerMockito.mock(DnpContextBuilder.class);
        PowerMockito.when(builder.getLogger()).thenReturn(logger);

        TLAuthzTokenFactory factory = new TLAuthzTokenFactory();

        System.setProperty("local", "true");
        TLAuthzTokenClient client = factory.getTokenClient(builder);

        assertTrue(StringUtils.isNotEmpty(client.getNetworkNodeId()));
    }
}
