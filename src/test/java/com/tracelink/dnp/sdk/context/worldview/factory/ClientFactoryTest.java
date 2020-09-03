package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticSearchClient;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.CreateIndexRequest;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;

import org.mockito.BDDMockito;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.elasticsearch.ElasticsearchContainer;

import java.util.List;

import static com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImplTest.*;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.spy;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticSearchClientFactory.class})
public class ClientFactoryTest {

    private static RestHighLevelClient restHighLevelClient;
    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static ClientFactory clientFactoryMock;

    @Mock
    private static EventHeaders eventHeaders;

    @Mock
    private static Vertx vertx;


    @BeforeClass
    public static void startContainers() throws Exception {
        ElasticsearchContainer container = new ElasticsearchContainer(ELASTICSEARCH_DOCKER_IMAGE);
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        CreateIndexRequest createMutableIndexRequest =
                new CreateIndexRequest(BaseElasticSearchClient.getIndexByType(ESTypeEnum.MUTABLE));
        CreateIndexRequest createWriteOnceIndexRequest =
                new CreateIndexRequest(BaseElasticSearchClient.getIndexByType(ESTypeEnum.WRITE_ONCE));
        restHighLevelClient.indices().create(createMutableIndexRequest, RequestOptions.DEFAULT);
        restHighLevelClient.indices().create(createWriteOnceIndexRequest, RequestOptions.DEFAULT);

        moduleContext = Mockito.mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(ElasticSearchClientRxImpl.class, moduleContext);
        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext,contextLogger))
                .willReturn(Mockito.mock(AwsHub.class));
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        clientFactoryMock = spy(new ElasticSearchClientFactory(contextLogger, eventHeaders, moduleContext, vertx));

    }
    @Test
    public void testLoadMappingsIntoElasticsearch() throws Exception {

        String dnpUserMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json");
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        List<String> mappings = List.of(dnpUserMapping, dnpHikeMapping);
        PowerMockito.doReturn(mappings).when(clientFactoryMock, "getElasticsearchMapping");

        List<AcknowledgedResponse> response = clientFactoryMock.loadElasticsearchMapping(restHighLevelClient);
        assertEquals(true, response.get(0).isAcknowledged());


    }

}