package com.tracelink.dnp.sdk.smclient.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class VaultKeyLoaderFactoryTest {

    private static final String APP_NAME = "environment-manager";

//    @Test
//    public void testGetOrCreateInstance() throws InterruptedException {
//        DnpContextRx mockedContext = mockContext();
//        VaultKeyLoaderFactory.getOrCreateInstance(mockedContext)
//                .test()
//                .await();
//    }

    private DnpContextRx mockContext() {
        EventHeaders mockedEventHeaders = mock(EventHeaders.class);
        when(mockedEventHeaders.appName()).thenReturn(APP_NAME);

        Headers mockedHeaders = mock(Headers.class);
        when(mockedHeaders.event()).thenReturn(mockedEventHeaders);

        DnpContextRx mockedContext = mock(DnpContextRx.class);
        when(mockedContext.headers()).thenReturn(mockedHeaders);

        TransportClientRx mockedTransportClient = mock(TransportClientRx.class);
        when(mockedContext.transport()).thenReturn(mockedTransportClient);

        ConfigurationClient mockedConfigClient = mock(ConfigurationClient.class);
        when(mockedContext.configuration()).thenReturn(mockedConfigClient);

        MetricClient mockedMetricClient = mock(MetricClient.class);
        when(mockedContext.metric()).thenReturn(mockedMetricClient);

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(VaultKeyLoaderFactoryTest.class);
        when(mockedContext.log()).thenReturn(logger);

        return mockedContext;
    }
}