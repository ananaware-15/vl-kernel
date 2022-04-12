package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.BDDMockito;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.elasticsearch.ElasticsearchContainer;

import java.io.IOException;
import java.util.List;

import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_DOCKER_IMAGE;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_USERNAME;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_PASSWORD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.spy;

@Ignore
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchUtils.class, RestHighLevelClient.class})
public class ClientFactoryTest {

    private static final Vertx vertx = Vertx.vertx();
    private static final String CLUSTER_NAME = "cluster.name";
    private static RestHighLevelClient restHighLevelClient;
    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static ClientFactory clientFactoryMock;
    private static WvAccessControls wvAccessControlsMock;
    private static EventHeaders eventHeaders;
    private static SchemaValidator schemaValidator;
    private static SolutionClient solutionClient;
    private static ElasticsearchClientRxFactory elasticsearchClientRxFactory;
    private static io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient mockRestHighLevelClientRx =
            PowerMockito.mock(io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient.class);

    @BeforeClass
    public static void startContainers() {
        ElasticsearchContainer container = new ElasticsearchContainer(ELASTICSEARCH_DOCKER_IMAGE);
        container.addEnv(CLUSTER_NAME, "devkubvir-plattest03-wv-es");
        container.start();


        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MAT);

        schemaValidator = new SchemaValidator(SchemaType.ELASTICSEARCH);

        moduleContext = Mockito.mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);
        io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient restHighLevelClientRx = io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient
                .create(vertx, RestClient.builder(
                        HttpHost.create(container.getHttpHostAddress())));

        eventHeaders = Mockito.mock(EventHeaders.class);
        wvAccessControlsMock = Mockito.mock(WvAccessControls.class);

        // init metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ElasticsearchClientRxImpl.class, ModuleContext.builder().build());

        solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id())
                .thenReturn("defaultSolutionId");

        PowerMockito.when(moduleContext.getModuleName()).thenReturn("mockModuleName");
        PowerMockito.when(moduleContext.getAppName()).thenReturn("mockAppName");
        elasticsearchClientRxFactory = new ElasticsearchClientRxFactory(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders), moduleContext, vertx, wvAccessControlsMock,
                Mockito.mock(RedisClient.class), solutionClient);

    }

    /**
     * Build the client factory spy
     */
    @Before
    public void buildClientFactorySpy() {
        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext, contextLogger))
                .willReturn(Mockito.mock(AwsHub.class));
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        clientFactoryMock = spy(new ElasticsearchClientFactory(contextLogger, DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext, vertx, wvAccessControlsMock, Mockito.mock(RedisClient.class), solutionClient));
    }

    @Test
    public void testLoadMappingsIntoElasticsearch() throws Exception {

        var testMapping = BaseElasticsearchClientTest.getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, "appName", contextLogger))
                .willReturn(testMapping);
        List<AcknowledgedResponse> response = ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient,
                vertx, "appName", contextLogger);
        assertTrue(response.get(0).isAcknowledged());

        Request mappingRequest = new Request("GET",
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                        ElasticsearchActionType.READ) + "/_mapping");
        Response mappingResponse = restHighLevelClient.getLowLevelClient().performRequest(mappingRequest);

        JsonObject mappingJson = JsonObject.fromJson(EntityUtils.toString(mappingResponse.getEntity())).get();
        assertEquals("text", mappingJson.getJsonObject("mutable")
                .getJsonObject("mappings")
                .getJsonObject("properties")
                .getJsonObject("dnpUser")
                .getJsonObject("properties")
                .getJsonObject("username").getString("type"));
    }

    @Test(expected = ElasticsearchInitializationException.class)
    public void testLoadMappingsFieldWithConflictingType() throws Exception {

        String dnpUserMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json");
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        String schemaIdTypeConflictMapping = ResourceUtils
                .loadResource("/elasticsearch/additional_mappings/schemaIdTypeConflict.mapping.json");
        List<String> mappings = List.of(dnpUserMapping, dnpHikeMapping, schemaIdTypeConflictMapping);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(any(), anyString(), any())).willReturn(mappings);

        try {
            ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient,
                    vertx, "appName", contextLogger);
        } catch (ElasticsearchInitializationException exception) {
            assert(exception.getMessage().contains("Cannot initialize Elasticsearch mappings"));
            throw exception;
        }
    }

    @Test
    public void testGetDomainName() {
        try {
            String domainName = elasticsearchClientRxFactory.getDomainName(restHighLevelClient);
            contextLogger.info("Domain name = " + domainName);
            assertEquals(domainName, "devkubvir-plattest03-wv-es");
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}