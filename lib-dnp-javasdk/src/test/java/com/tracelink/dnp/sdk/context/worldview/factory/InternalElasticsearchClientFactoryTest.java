package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
//import io.reactiverse.opensearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit test class for the {@link InternalElasticsearchClientFactory} class
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({AwsHub.class, AwsClientConfigRegistry.class})
public class InternalElasticsearchClientFactoryTest {

    private final ContextLogger contextLogger = mock(ContextLogger.class);
    private final Vertx vertx = mock(Vertx.class);
    private final ModuleContext moduleContext = mock(ModuleContext.class);
    private final AwsHub awsHub = mock(AwsHub.class);

    private InternalElasticsearchClientFactory internalElasticsearchClientFactory;

    /**
     * To prepare mock objects for each UT
     */
    @Before
    public void beforeEach() {
        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.when(AwsHub.getInstance(vertx, moduleContext, contextLogger)).thenReturn(awsHub);

        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        PowerMockito.when(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .thenReturn(mock(AwsClientConfiguration.class));

        internalElasticsearchClientFactory =
                new InternalElasticsearchClientFactory(contextLogger, vertx, moduleContext);
    }

    /**
     * Unit test for getClient unit
     */
    @Test
    public void getClientTest() {
        org.opensearch.client.RestHighLevelClient restHighLevelClientStub =
                mock(org.opensearch.client.RestHighLevelClient.class);
        when(awsHub.getClient(any(String.class),
                any(CoreClientFactory.class), any(),
                any(ContextLogger.class),
                any(AwsClientConfiguration.class)))
                .thenReturn(restHighLevelClientStub);

        org.opensearch.client.RestHighLevelClient restHighLevelClientActual =
                internalElasticsearchClientFactory.getClient();
        assertEquals(restHighLevelClientStub, restHighLevelClientActual);
    }

//    /**
//     * Unit test for getRxClient unit
//     */
//    @Test
//    public void getRxClientTest() {
//        RestHighLevelClient restHighLevelClientRxStub = mock(RestHighLevelClient.class);
//        when(awsHub.getClient(any(String.class),
//                any(CoreClientFactory.class), any(),
//                any(ContextLogger.class),
//                any(AwsClientConfiguration.class)))
//                .thenReturn(restHighLevelClientRxStub);
//
//        RestHighLevelClient restHighLevelClientRxActual = internalElasticsearchClientFactory.getRxClient();
//        assertEquals(restHighLevelClientRxStub, restHighLevelClientRxActual);
//    }
}
