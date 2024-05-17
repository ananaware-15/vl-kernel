package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.GetIndexTemplatesRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesResponse;
import org.elasticsearch.client.indices.IndexTemplatesExistRequest;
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

import java.util.List;

import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_DOCKER_IMAGE;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_USERNAME;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_PASSWORD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyInt;

@Ignore
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchUtils.class, RestHighLevelClient.class, SubTypeUtils.class})
public class ElasticsearchUtilsTest {

    private static final Vertx vertx = Vertx.vertx();
    private static final String CLUSTER_NAME = "cluster.name";
    private static RestHighLevelClient restHighLevelClient;
    private static ContextLogger contextLogger;
    private static ElasticsearchContainer container;
    private static final String SCHEMA_JSON_TEST = ResourceUtils.loadResource("schemas/opus/new/wv.dnp-user-schema-subtype-not-supported.v1.json");
    private static final String SCHEMA_JSON_TEST_SUBTYPE = ResourceUtils.loadResource("schemas/opus/new/wv.dnp-user-schema-subtype.v1.json");


    @BeforeClass
    public static void startContainers() {
        container = new ElasticsearchContainer(ELASTICSEARCH_DOCKER_IMAGE);
        container.addEnv(CLUSTER_NAME, "devkubvir-plattest03-wv-es");
        container.start();


        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE, null, shouldPushISMPolicyAndUltrawarmEnabled);

        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);
        io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient restHighLevelClientRx = io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient
                .create(vertx, RestClient.builder(
                        HttpHost.create(container.getHttpHostAddress())));

        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id())
                .thenReturn("defaultSolutionId");

        PowerMockito.when(moduleContext.getModuleName()).thenReturn("mockModuleName");
        PowerMockito.when(moduleContext.getAppName()).thenReturn("mockAppName");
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

    @Test
    public void testLoadInputEsMappingsIntoElasticsearch() throws Exception {

        var testMapping = BaseElasticsearchClientTest.getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        List<AcknowledgedResponse> response = ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, testMapping);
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

    @Test
    public void testLoadMappingsIntoElasticsearchWithTemplateUpdate() throws Exception {

        var elasticsearchEndpoint = "http://" + container.getHttpHostAddress();

        var indexTemplate = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_template";
        String templateUrl = elasticsearchEndpoint + "/_template/" + indexTemplate;
        ElasticsearchIndexUtils.createElasticsearchISMComponent(ESIndexTypeEnum.WRITE_ONCE, "template_test",
                templateUrl, elasticsearchEndpoint);

        IndexTemplatesExistRequest indexTemplatesExistRequest =
                new IndexTemplatesExistRequest(indexTemplate);
        boolean indexTemplateExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                RequestOptions.DEFAULT);
        assertTrue(indexTemplateExists);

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

        GetIndexTemplatesRequest getIndexTemplatesRequest = new GetIndexTemplatesRequest(indexTemplate);
        GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                .indices()
                .getIndexTemplate(getIndexTemplatesRequest, RequestOptions.DEFAULT);
        assertEquals(1, getTemplatesResponse.getIndexTemplates().size());
        assertEquals("text", JsonObject.of(getTemplatesResponse.getIndexTemplates().get(0).mappings().getSourceAsMap())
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
    public void testvalidateSubtypeFieldAgainstESSchema() throws Exception {
        String payload = "{ \"id\": \"Test 2222\", \"schemaId\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"subType\": \"ooo\",\"currentSubState\": \"trueSubState\", \"currentBaseState\": \"trueState\", \"schemaVersion\": 3, \"dataVersion\": 1, \"objectType\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"tlqe-jswvtestapp:tlqeESJSDnpUser\": { \"tlqeESNotes\": \"testNote\", \"tlqeESBranch\" : \"BBKS-Test\", \"tlqeESUsername\" : \"testsdf23s23df\" } }";
        SchemaValidator schemaValidator = PowerMockito.mock(SchemaValidator.class);
        String schema = SCHEMA_JSON_TEST_SUBTYPE;
        Schema schema1 = PowerMockito.mock(Schema.class);
        PowerMockito.when(schemaValidator.getSchema(anyString(), anyInt())).thenReturn(schema1);
        PowerMockito.when(schema1.getSchemaContent()).thenReturn(schema);
        SubTypeUtils.validateSubTypeFieldAgainstSchema(null, contextLogger, schemaValidator, null, payload)
                .test().assertNoErrors().awaitCount(1);
    }

    @Test
    public void testvalidateSubtypeFieldAgainstESSchemaCachedValue() throws Exception {
        String payload = "{ \"id\": \"Test 2222\", \"schemaId\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"subType\": \"ooo\",\"currentSubState\": \"trueSubState\", \"currentBaseState\": \"trueState\", \"schemaVersion\": 3, \"dataVersion\": 1, \"objectType\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"tlqe-jswvtestapp:tlqeESJSDnpUser\": { \"tlqeESNotes\": \"testNote\", \"tlqeESBranch\" : \"BBKS-Test\", \"tlqeESUsername\" : \"testsdf23s23df\" } }";
        SchemaValidator schemaValidator = PowerMockito.mock(SchemaValidator.class);
        String schema = SCHEMA_JSON_TEST_SUBTYPE;
        Schema schema1 = PowerMockito.mock(Schema.class);
        PowerMockito.when(schemaValidator.getSchema(anyString(), anyInt())).thenReturn(schema1);
        PowerMockito.when(schema1.getSchemaContent()).thenReturn(schema);
        SubTypeUtils.validateSubTypeFieldAgainstSchema(null, contextLogger, schemaValidator, null, payload)
                .test().assertNoErrors().awaitCount(1);
        SubTypeUtils.validateSubTypeFieldAgainstSchema(null, contextLogger, schemaValidator, null, payload)
        .test().assertNoErrors().awaitCount(1);
    }

    @Test
    public void testvalidateSubtypeFieldAgainstESSchemaErrorScenario() throws Exception {
        String payload = "{ \"id\": \"Test 2222\", \"schemaId\": \"tlqe-jswvtestapp:tlqeESJSDnpUser1\", \"subType\": \"ooo\",\"currentSubState\": \"trueSubState\", \"currentBaseState\": \"trueState\", \"schemaVersion\": 3, \"dataVersion\": 1, \"objectType\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"tlqe-jswvtestapp:tlqeESJSDnpUser\": { \"tlqeESNotes\": \"testNote\", \"tlqeESBranch\" : \"BBKS-Test\", \"tlqeESUsername\" : \"testsdf23s23df\" } }";
        SchemaValidator schemaValidator = PowerMockito.mock(SchemaValidator.class);
        String schema = SCHEMA_JSON_TEST;
        Schema schema1 = PowerMockito.mock(Schema.class);
        PowerMockito.when(schemaValidator.getSchema(anyString(), anyInt())).thenReturn(schema1);
        PowerMockito.when(schema1.getSchemaContent()).thenReturn(schema);
        SubTypeUtils.validateSubTypeFieldAgainstSchema(null, contextLogger, schemaValidator, null, payload)
            .test()
            .assertError(err -> err.getCause().getMessage().equals("Error: schema doesn't support subType. Primary Key: tlqe-jswvtestapp:tlqeESJSDnpUser1#3"));
    }
}