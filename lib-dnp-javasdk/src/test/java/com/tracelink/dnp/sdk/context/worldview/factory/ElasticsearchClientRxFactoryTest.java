package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthResponse;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.ClusterClient;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.rest.RestStatus;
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

import java.util.ArrayList;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.powermock.api.mockito.PowerMockito.doThrow;

/**
 * This is a unit test class for {@ElasticsearchClientRxFactory} class.
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({AwsHub.class, ElasticsearchCoreClientFactory.class, ResponseException.class, ClusterClient.class, org.elasticsearch.client.RestHighLevelClient.class, ElasticsearchIndexUtils.class, ElasticsearchUtils.class})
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
    private DnpContextRx dnpContextRx;

    @Mock
    private AwsHub awsHub;

    private ElasticsearchClientRxFactory elasticsearchClientRxFactory;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.when(AwsHub.getInstance(vertx, moduleContext, contextLogger)).thenReturn(awsHub);

        elasticsearchClientRxFactory = new ElasticsearchClientRxFactory(contextLogger, dnpHeaderData,
                moduleContext, vertx, wvAccessControls, redisClient, dnpContextRx);
    }

    @Test
    public void testCreateClient() throws Exception {
        RestHighLevelClient restHighLevelRxClientMock = PowerMockito.mock(RestHighLevelClient.class);
        org.elasticsearch.client.RestHighLevelClient restHighLevelClientMock = PowerMockito.mock(org.elasticsearch.client.RestHighLevelClient.class);

        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn("default");
        Mockito.when(awsHub.getClient(any(), any(), eq(io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelRxClientMock);
        Mockito.when(awsHub.createClient(any(), any(), eq(io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelRxClientMock);
        Mockito.when(awsHub.getClient(any(), any(), eq(org.elasticsearch.client.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelClientMock);
        Mockito.when(awsHub.createClient(any(), any(), eq(org.elasticsearch.client.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelClientMock);

        PowerMockito.mockStatic(ElasticsearchCoreClientFactory.class);
        PowerMockito.when(ElasticsearchCoreClientFactory.getElasticsearchEndpoint(any())).thenReturn(CoreClientFactory.DEFAULT_ES_ENDPOINT);
        ClusterClient clusterClient = PowerMockito.mock(ClusterClient.class);
        PowerMockito.when(restHighLevelClientMock.cluster()).thenReturn(clusterClient);
        ClusterHealthResponse clusterHealthResponse = mock(ClusterHealthResponse.class);
        Mockito.when(clusterHealthResponse.getClusterName()).thenReturn("test-cluster-name");

        Mockito.doReturn(clusterHealthResponse).when(clusterClient).health(any(), any());

        PowerMockito.mockStatic(ElasticsearchIndexUtils.class);
        PowerMockito.mockStatic(ElasticsearchUtils.class);

        List<AcknowledgedResponse> mockedResponseList = new ArrayList<>();
        AcknowledgedResponse response1 = Mockito.mock(AcknowledgedResponse.class);
        AcknowledgedResponse response2 = Mockito.mock(AcknowledgedResponse.class);
        mockedResponseList.add(response1);
        mockedResponseList.add(response2);
        PowerMockito.when(ElasticsearchUtils.loadElasticsearchMapping(any(), any(), any(), anyBoolean(), anyBoolean())).thenReturn(mockedResponseList);

        elasticsearchClientRxFactory.createClient();

        // Verify that the clusterClient.health() method is invoked once
        Mockito.verify(clusterClient, Mockito.times(1)).health(Mockito.any(), Mockito.any());
    }

    @Test
    public void testCreateClient_withTokenExpiryException() throws Exception {
        RestHighLevelClient restHighLevelRxClientMock = PowerMockito.mock(RestHighLevelClient.class);
        org.elasticsearch.client.RestHighLevelClient restHighLevelClientMock = PowerMockito.mock(org.elasticsearch.client.RestHighLevelClient.class);

        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn("default");
        Mockito.when(awsHub.getClient(any(), any(), eq(io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelRxClientMock);
        Mockito.when(awsHub.createClient(any(), any(), eq(io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelRxClientMock);
        Mockito.when(awsHub.getClient(any(), any(), eq(org.elasticsearch.client.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelClientMock);
        Mockito.when(awsHub.createClient(any(), any(), eq(org.elasticsearch.client.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelClientMock);

        PowerMockito.mockStatic(ElasticsearchCoreClientFactory.class);
        PowerMockito.when(ElasticsearchCoreClientFactory.getElasticsearchEndpoint(any())).thenReturn(CoreClientFactory.DEFAULT_ES_ENDPOINT);
        ClusterClient clusterClient = PowerMockito.mock(ClusterClient.class);
        PowerMockito.when(restHighLevelClientMock.cluster()).thenReturn(clusterClient);
        ClusterHealthResponse clusterHealthResponse = mock(ClusterHealthResponse.class);
        Mockito.when(clusterHealthResponse.getClusterName()).thenReturn("test-cluster-name");

        // To throw the error for the first call and then return the valid mock response in subsequent call.
        var responseException = PowerMockito.mock(ResponseException.class);
        PowerMockito.when(responseException.getMessage()).thenReturn("The security token included in the request is expired");
        doThrow(new ElasticsearchStatusException("Unable to parse response body", RestStatus.fromCode(403), responseException)).doReturn(clusterHealthResponse).when(clusterClient).health(any(), any());

        PowerMockito.mockStatic(ElasticsearchIndexUtils.class);
        PowerMockito.mockStatic(ElasticsearchUtils.class);

        List<AcknowledgedResponse> mockedResponseList = new ArrayList<>();
        AcknowledgedResponse response1 = Mockito.mock(AcknowledgedResponse.class);
        AcknowledgedResponse response2 = Mockito.mock(AcknowledgedResponse.class);
        mockedResponseList.add(response1);
        mockedResponseList.add(response2);
        PowerMockito.when(ElasticsearchUtils.loadElasticsearchMapping(any(), any(), any(), anyBoolean(), anyBoolean())).thenReturn(mockedResponseList);

        elasticsearchClientRxFactory.createClient();

        // Verify that the clusterClient.health() method is invoked twice
        Mockito.verify(clusterClient, Mockito.times(2)).health(Mockito.any(), Mockito.any());
    }

    @Test
    public void testCreateClient_withExceptionOtherThanTokenExpiry() throws Exception {
        RestHighLevelClient restHighLevelRxClientMock = PowerMockito.mock(RestHighLevelClient.class);
        org.elasticsearch.client.RestHighLevelClient restHighLevelClientMock = PowerMockito.mock(org.elasticsearch.client.RestHighLevelClient.class);

        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn("default");
        Mockito.when(awsHub.getClient(any(), any(), eq(io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelRxClientMock);
        Mockito.when(awsHub.createClient(any(), any(), eq(io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelRxClientMock);
        Mockito.when(awsHub.getClient(any(), any(), eq(org.elasticsearch.client.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelClientMock);
        Mockito.when(awsHub.createClient(any(), any(), eq(org.elasticsearch.client.RestHighLevelClient.class), any(), any())).thenReturn(restHighLevelClientMock);

        PowerMockito.mockStatic(ElasticsearchCoreClientFactory.class);
        PowerMockito.when(ElasticsearchCoreClientFactory.getElasticsearchEndpoint(any())).thenReturn(CoreClientFactory.DEFAULT_ES_ENDPOINT);
        ClusterClient clusterClient = PowerMockito.mock(ClusterClient.class);
        PowerMockito.when(restHighLevelClientMock.cluster()).thenReturn(clusterClient);
        ClusterHealthResponse clusterHealthResponse = mock(ClusterHealthResponse.class);
        Mockito.when(clusterHealthResponse.getClusterName()).thenReturn("test-cluster-name");

        RuntimeException expectedException = new RuntimeException("Error other than token expiry");
        doThrow(expectedException).doReturn(clusterHealthResponse).when(clusterClient).health(any(), any());

        PowerMockito.mockStatic(ElasticsearchIndexUtils.class);
        PowerMockito.mockStatic(ElasticsearchUtils.class);

        List<AcknowledgedResponse> mockedResponseList = new ArrayList<>();
        AcknowledgedResponse response1 = Mockito.mock(AcknowledgedResponse.class);
        AcknowledgedResponse response2 = Mockito.mock(AcknowledgedResponse.class);
        mockedResponseList.add(response1);
        mockedResponseList.add(response2);
        PowerMockito.when(ElasticsearchUtils.loadElasticsearchMapping(any(), any(), any(), anyBoolean(), anyBoolean())).thenReturn(mockedResponseList);

        try {
            elasticsearchClientRxFactory.createClient();
            // If the code reaches this point, the test fails
            throw new AssertionError("Expected RuntimeException was not thrown");
        } catch (RuntimeException e) {
            // Assert that the error message matches the expected message
            Assert.assertEquals(expectedException.getMessage(), e.getMessage());
        }

        // Verify that the clusterClient.health() method is invoked once
        Mockito.verify(clusterClient, Mockito.times(1)).health(Mockito.any(), Mockito.any());
    }
}


