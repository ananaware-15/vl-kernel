package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
//import io.reactiverse.opensearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.client.ClusterClient;
import org.opensearch.client.ResponseException;
import org.opensearch.core.rest.RestStatus;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Matchers.anyString;
import static org.mockito.Mockito.times;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;

/**
 * This is a unit test class for {@ElasticsearchClientRxFactory} class.
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({AwsHub.class, ElasticsearchCoreClientFactory.class, ResponseException.class, ClusterClient.class, org.opensearch.client.RestHighLevelClient.class, ElasticsearchIndexUtils.class, ElasticsearchUtils.class})
public class ElasticsearchClientRxFactoryTest {

    @Mock
    private ContextLogger contextLogger;

    @Mock
    private DnpHeaderData dnpHeaderData;

    @Mock
    private ModuleContext moduleContext;

    @Mock
    private Vertx vertx;

    @Mock
    private WvAccessControls wvAccessControls;

    @Mock
    private RedisClient redisClient;

    @Mock
    private DnpContextRxImpl dnpContextRx;

    @Mock
    private AwsHub awsHub;

    private ElasticsearchClientRxFactory elasticsearchClientRxFactory;

    private static EventClientRx eventClientRxMock;
    private static TransportClientRx transportClientRxMock;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.when(AwsHub.getInstance(vertx, moduleContext, contextLogger)).thenReturn(awsHub);
        Mockito.when(moduleContext.getApplicationName()).thenReturn("opensearch-manager");

        transportClientRxMock = Mockito.mock(TransportClientRx.class);
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRxMock);
        Mockito.when(transportClientRxMock.events()).thenReturn(eventClientRxMock);
        elasticsearchClientRxFactory = new ElasticsearchClientRxFactory(contextLogger, dnpHeaderData,
                moduleContext, vertx, wvAccessControls, redisClient, dnpContextRx);
    }

    @Test
    public void testCreateClient() throws Exception {
//        RestHighLevelClient restHighLevelRxClientMock = PowerMockito.mock(RestHighLevelClient.class);
        org.opensearch.client.RestHighLevelClient restHighLevelClientMock = PowerMockito.mock(org.opensearch.client.RestHighLevelClient.class);

        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn("default");
//        Mockito.when(awsHub.getClient(any(), any(), eq(io.reactiverse.opensearch.client.reactivex.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelRxClientMock);
//        Mockito.when(awsHub.createClient(any(), any(), eq(io.reactiverse.opensearch.client.reactivex.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelRxClientMock);
        Mockito.when(awsHub.getClient(any(), any(), eq(org.opensearch.client.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelClientMock);
        Mockito.when(awsHub.createClient(any(), any(), eq(org.opensearch.client.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelClientMock);

        PowerMockito.mockStatic(ElasticsearchCoreClientFactory.class);
        PowerMockito.when(ElasticsearchCoreClientFactory.getElasticsearchEndpoint(any())).thenReturn(CoreClientFactory.DEFAULT_ES_ENDPOINT);

        PowerMockito.mockStatic(ElasticsearchIndexUtils.class);

        elasticsearchClientRxFactory.createClient();

        verifyStatic(ElasticsearchIndexUtils.class, times(1));
        ElasticsearchIndexUtils.pushESPolicyWithLock(any(), any(), any(), anyString(), any());
    }
}


