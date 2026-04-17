package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchMappingParsingException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.util.EntityUtils;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.BDDMockito;
import org.mockito.Mockito;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.indices.alias.Alias;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.client.IndicesClient;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Response;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.GetIndexTemplatesRequest;
import org.opensearch.client.indices.GetIndexTemplatesResponse;
import org.opensearch.client.indices.IndexTemplateMetadata;
import org.opensearch.client.indices.IndexTemplatesExistRequest;
import org.opensearch.client.indices.PutIndexTemplateRequest;
import org.opensearch.client.indices.PutMappingRequest;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.testcontainers.OpensearchContainer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_DOCKER_IMAGE;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_PASSWORD;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_USERNAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*","com.sun.jna.*",           // JNA support
        "org.testcontainers.*",    // TestContainers
        "com.github.dockerjava.*", // Docker Java client
        "org.apache.http.*",       // HTTP client used by Docker
        "javax.net.*",             // Network operations
        "java.net.*",              // Network operations
        "sun.security.*",          // Security providers
        "javax.crypto.*"           // Crypto operations
})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchUtils.class, RestHighLevelClient.class, SubTypeUtils.class, IndicesClient.class})
public class ElasticsearchUtilsTest {

    private static final Vertx vertx = Vertx.vertx();
    private static final String CLUSTER_NAME = "cluster.name";
    private static RestHighLevelClient restHighLevelClient;
    private static RestHighLevelClient restHighLevelClient1;
    private static ContextLogger contextLogger;
    private static OpensearchContainer container;
    private static String elasticsearchEndpoint;
    private static RedisClient redisClient = mock(RedisClient.class);
    private static final String SCHEMA_JSON_TEST = ResourceUtils.loadResource("schemas/opus/new/wv.dnp-user-schema-subtype-not-supported.v1.json");
    private static final String SCHEMA_JSON_TEST_SUBTYPE = ResourceUtils.loadResource("schemas/opus/new/wv.dnp-user-schema-subtype.v1.json");


    @BeforeClass
    public static void startContainers() {
        container = new OpensearchContainer(DockerImageName.parse(ELASTICSEARCH_DOCKER_IMAGE));
        container.addEnv(CLUSTER_NAME, "devkubvir-plattest03-wv-es");
        container.start();


        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        elasticsearchEndpoint = container.getHttpHostAddress();
        Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);
        ElasticsearchIndexUtils.createIndices(restHighLevelClient, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled,
                redisClient);

        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(ElasticsearchUtils.class, moduleContext);
//        io.reactiverse.opensearch.client.reactivex.RestHighLevelClient restHighLevelClientRx = io.reactiverse.opensearch.client.reactivex.RestHighLevelClient
//                .create(vertx, RestClient.builder(
//                        HttpHost.create(container.getHttpHostAddress())));

        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id())
                .thenReturn("defaultSolutionId");

        restHighLevelClient1 = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));
    }

    @AfterClass
    public static void after() {
        container.stop();
    }


    @Test
    public void testLoadMappingsIntoElasticsearch() throws Exception {

        var testMapping = BaseElasticsearchClientTest.getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, "appName", contextLogger))
                .willReturn(testMapping);
        List<AcknowledgedResponse> response =
                ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, testMapping, false, false);
        assertTrue(response.get(0).isAcknowledged());

        Request mappingRequest = new Request("GET",
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                        ElasticsearchActionType.READ) + "/_mapping");
        Response mappingResponse = restHighLevelClient.getLowLevelClient().performRequest(mappingRequest);

        JsonObject mappingJson = JsonObject.fromJson(EntityUtils.toString(mappingResponse.getEntity())).get();
        assertEquals("text", mappingJson.getJsonObject("mutable")
                .getJsonObject("mappings")
                .getJsonObject("properties")
                .getJsonObject("tlqe:dnpUser")
                .getJsonObject("properties")
                .getJsonObject("username").getString("type"));
    }

    /**
     * Tests the loading of Vector Database mappings into Elasticsearch.
     *
     * @throws Exception if any error occurs during mapping loading, Elasticsearch communication,
     *                   or response validation
     */
    @Test
    public void testLoadVectorDBMappingsIntoElasticsearch() throws Exception {

        var testMapping = BaseElasticsearchClientTest.getTestVDBMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, "appName", contextLogger))
                .willReturn(testMapping);
        List<AcknowledgedResponse> response =
                ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, testMapping, false, true);
        assertTrue(response.get(0).isAcknowledged());

        Request mappingRequest = new Request("GET",
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.VECTOR,
                        ElasticsearchActionType.READ) + "/_mapping");
        Response mappingResponse = restHighLevelClient.getLowLevelClient().performRequest(mappingRequest);

        JsonObject mappingJson = JsonObject.fromJson(EntityUtils.toString(mappingResponse.getEntity())).get();
        assertEquals("text", mappingJson.getJsonObject("vector")
                .getJsonObject("mappings")
                .getJsonObject("properties")
                .getJsonObject("demo-motd:testPersisterEngine20")
                .getJsonObject("properties")
                .getJsonObject("extractedTerms").getString("type"));
    }

    @Test
    public void testLoadMappingsIntoElasticsearchWithTemplateUpdate() throws Exception {

        var elasticsearchEndpoint = container.getHttpHostAddress();

        var indexTemplate = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_template";
        String templateUrl = elasticsearchEndpoint + "/_template/" + indexTemplate;
        ElasticsearchIndexUtils.createElasticsearchISMComponent(ESIndexTypeEnum.WRITE_ONCE, "template_test",
                templateUrl, elasticsearchEndpoint, redisClient);

        IndexTemplatesExistRequest indexTemplatesExistRequest =
                new IndexTemplatesExistRequest(indexTemplate);
        boolean indexTemplateExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                RequestOptions.DEFAULT);
        assertTrue(indexTemplateExists);

        var testMapping = BaseElasticsearchClientTest.getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, "appName", contextLogger))
                .willReturn(testMapping);
        List<AcknowledgedResponse> response =
                ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, testMapping, false, false);
        assertTrue(response.get(0).isAcknowledged());

        Request mappingRequest = new Request("GET",
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                        ElasticsearchActionType.READ) + "/_mapping");
        Response mappingResponse = restHighLevelClient.getLowLevelClient().performRequest(mappingRequest);

        JsonObject mappingJson = JsonObject.fromJson(EntityUtils.toString(mappingResponse.getEntity())).get();
        assertEquals("text", mappingJson.getJsonObject("mutable")
                .getJsonObject("mappings")
                .getJsonObject("properties")
                .getJsonObject("tlqe:dnpUser")
                .getJsonObject("properties")
                .getJsonObject("username").getString("type"));

        GetIndexTemplatesRequest getIndexTemplatesRequest = new GetIndexTemplatesRequest(indexTemplate);
        GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                .indices()
                .getIndexTemplate(getIndexTemplatesRequest, RequestOptions.DEFAULT);
        assertEquals(1, getTemplatesResponse.getIndexTemplates().size());
        assertEquals("text", JsonObject.of(getTemplatesResponse.getIndexTemplates().get(0).mappings().getSourceAsMap())
                .getJsonObject("properties")
                .getJsonObject("tlqe:dnpUser")
                .getJsonObject("properties")
                .getJsonObject("username").getString("type"));
    }

    @Test(expected = ElasticsearchInitializationException.class)
    public void testLoadMappingsFieldWithConflictingType() {

        String dnpUserMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json");
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        String schemaIdTypeConflictMapping = ResourceUtils
                .loadResource("/elasticsearch/additional_mappings/schemaIdTypeConflict.mapping.json");
        List<String> mappings = List.of(dnpUserMapping, dnpHikeMapping, schemaIdTypeConflictMapping);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(any(), anyString(), any())).willReturn(mappings);

        try {
            ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, mappings, false, false);
        } catch (ElasticsearchInitializationException exception) {
            assert(exception.getMessage().contains("Cannot initialize Elasticsearch mappings"));
            throw exception;
        }
    }

    /***
     * This unit test ensures that any settings passed to updateTemplate method will be merged with the existing template settings
     * and then persisted to opensearch via putTemplate.
     * @throws IOException
     */
    @Test
    public void test_updateTemplate_ensureThatSettingsPassedToMethodAreMergedWithExistingSettings() throws IOException {
        IndexTemplateMetadata writeOnceMockTemplate = mock(IndexTemplateMetadata.class);
        when(writeOnceMockTemplate.name())
                .thenReturn("write_once_template");
        when(writeOnceMockTemplate.settings())
                .thenReturn(Settings.builder().put("replica", 1).build());

        // Use Java Map as a stand-in for removed ImmutableOpenMap
        Map<String, AliasMetadata> aliasMap = Map.of(
                "write_once_read", AliasMetadata.builder("{}").build()
        );
        when(writeOnceMockTemplate.aliases()).thenAnswer(invocation -> {
            var casted = (Object) aliasMap; // safe for test stubbing
            return casted;
        });

        GetIndexTemplatesResponse mockResponse = mock(GetIndexTemplatesResponse.class);
        when(mockResponse.getIndexTemplates()).thenReturn(List.of(writeOnceMockTemplate));


        RestHighLevelClient mockedRestHighLevelClient = PowerMockito.mock(RestHighLevelClient.class);
        IndicesClient mockedIndicesClient = PowerMockito.mock(IndicesClient.class);
        when(mockedRestHighLevelClient.indices()).thenReturn(mockedIndicesClient);
        when(mockedRestHighLevelClient.indices()
                .getIndexTemplate(any(GetIndexTemplatesRequest.class), any(RequestOptions.class)))
                .thenReturn(mockResponse);
        when(mockedRestHighLevelClient.indices()
                .getIndexTemplate(any(GetIndexTemplatesRequest.class), any(RequestOptions.class)))
                .thenReturn(mockResponse);
        when(mockedRestHighLevelClient.indices()
                .putTemplate(any(PutIndexTemplateRequest.class), any(RequestOptions.class)))
                .thenReturn(new AcknowledgedResponse(true));

        Settings additionalSettings = Settings.builder().put("new-setting", 2).build();

        ElasticsearchUtils.updateTemplate(ESIndexTypeEnum.WRITE_ONCE, mockedRestHighLevelClient,
                Map.of("field", "{index: true}"), additionalSettings, null, contextLogger);

        ArgumentCaptor<PutIndexTemplateRequest> capturePutIndexRequest
                = ArgumentCaptor.forClass(PutIndexTemplateRequest.class);
        verify(mockedRestHighLevelClient.indices()).putTemplate(capturePutIndexRequest.capture(),
                any(RequestOptions.class));
        PutIndexTemplateRequest request = capturePutIndexRequest.getValue();
        assertEquals("2", request.settings().get("new-setting"));
        assertEquals("1", request.settings().get("replica"));
    }

    /**
     * Verifies that updateTemplate treats a 404 from getIndexTemplate as "template does not exist"
     * and exits without attempting putTemplate.
     */
    @Test
    public void test_updateTemplate_returnsWithoutPutWhenTemplateDoesNotExist() throws IOException {
        RestHighLevelClient mockedRestHighLevelClient = PowerMockito.mock(RestHighLevelClient.class);
        IndicesClient mockedIndicesClient = PowerMockito.mock(IndicesClient.class);
        when(mockedRestHighLevelClient.indices()).thenReturn(mockedIndicesClient);
        when(mockedIndicesClient.getIndexTemplate(any(GetIndexTemplatesRequest.class), any(RequestOptions.class)))
                .thenThrow(new OpenSearchStatusException("template missing", RestStatus.NOT_FOUND));

        AcknowledgedResponse response = ElasticsearchUtils.updateTemplate(ESIndexTypeEnum.WRITE_ONCE,
                mockedRestHighLevelClient, Map.of("field", "{index: true}"), null, null, contextLogger);

        assertFalse(response.isAcknowledged());
        verify(mockedIndicesClient, never()).putTemplate(any(PutIndexTemplateRequest.class),
                any(RequestOptions.class));
    }

    /**
     * This test method is designed to test the scenario where the Elasticsearch putMapping method throws
     * an ElasticsearchStatusException due to an expired security token.
     *
     * @throws Exception This method may throw an exception if the test fails.
     */
    @Test(expected = OpenSearchStatusException.class)
    public void testLoadMappingsFieldWithTokenExpiry() throws Exception {

        String dnpUserMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json");
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        String schemaIdTypeConflictMapping = ResourceUtils
                .loadResource("/elasticsearch/additional_mappings/schemaIdTypeConflict.mapping.json");
        List<String> mappings = List.of(dnpUserMapping, dnpHikeMapping, schemaIdTypeConflictMapping);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(any(), anyString(), any())).willReturn(mappings);

        PutMappingRequest request = new PutMappingRequest(BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.WRITE_ONCE,
                ElasticsearchActionType.WRITE));
        request.source(dnpUserMapping, XContentType.JSON);

        // When the putMapping method is called, return the mocked response
        when(restHighLevelClient1.indices().putMapping(request, RequestOptions.DEFAULT))
                .thenThrow(new OpenSearchStatusException("Unable to parse response body",
                        RestStatus.fromCode(403), new Exception("The security token included in the request is expired")));
        try {
            ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient1, contextLogger, mappings, false, false);
        } catch (OpenSearchStatusException exception) {
            assert(exception.getMessage().contains("The security token included in the request is expired"));
            throw exception;
        }
    }

    @Test
    public void testvalidateSubtypeFieldAgainstESSchema() throws Exception {
        String payload = "{ \"id\": \"Test 2222\", \"schemaId\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"subType\": \"ooo\",\"currentSubState\": \"trueSubState\", \"currentBaseState\": \"trueState\", \"schemaVersion\": 3, \"dataVersion\": 1, \"objectType\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"tlqe-jswvtestapp:tlqeESJSDnpUser\": { \"tlqeESNotes\": \"testNote\", \"tlqeESBranch\" : \"BBKS-Test\", \"tlqeESUsername\" : \"testsdf23s23df\" } }";
        ClientSchemaManager clientSchemaManager = PowerMockito.mock(ClientSchemaManager.class);
        String schema = SCHEMA_JSON_TEST_SUBTYPE;
        Schema schema1 = PowerMockito.mock(Schema.class);
        when(clientSchemaManager.getSchema(anyString(), anyInt())).thenReturn(Optional.ofNullable(schema1));
        when(schema1.getSchemaContent()).thenReturn(schema);
        SubTypeUtils.validateSubTypeFieldAgainstSchema(null, contextLogger, clientSchemaManager, payload)
                .test().assertNoErrors().awaitCount(1);
    }

    @Test
    public void testvalidateSubtypeFieldAgainstESSchemaCachedValue() throws Exception {
        String payload = "{ \"id\": \"Test 2222\", \"schemaId\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"subType\": \"ooo\",\"currentSubState\": \"trueSubState\", \"currentBaseState\": \"trueState\", \"schemaVersion\": 3, \"dataVersion\": 1, \"objectType\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"tlqe-jswvtestapp:tlqeESJSDnpUser\": { \"tlqeESNotes\": \"testNote\", \"tlqeESBranch\" : \"BBKS-Test\", \"tlqeESUsername\" : \"testsdf23s23df\" } }";
        ClientSchemaManager clientSchemaManager = PowerMockito.mock(ClientSchemaManager.class);
        String schema = SCHEMA_JSON_TEST_SUBTYPE;
        Schema schema1 = PowerMockito.mock(Schema.class);
        when(clientSchemaManager.getSchema(anyString(), anyInt())).thenReturn(Optional.ofNullable(schema1));
        when(schema1.getSchemaContent()).thenReturn(schema);
        SubTypeUtils.validateSubTypeFieldAgainstSchema(null, contextLogger, clientSchemaManager, payload)
                .test().assertNoErrors().awaitCount(1);
        SubTypeUtils.validateSubTypeFieldAgainstSchema(null, contextLogger, clientSchemaManager, payload)
        .test().assertNoErrors().awaitCount(1);
    }

    @Test
    public void testvalidateSubtypeFieldAgainstESSchemaErrorScenario() throws Exception {
        String payload = "{ \"id\": \"Test 2222\", \"schemaId\": \"tlqe-jswvtestapp:tlqeESJSDnpUser1\", \"subType\": \"ooo\",\"currentSubState\": \"trueSubState\", \"currentBaseState\": \"trueState\", \"schemaVersion\": 3, \"dataVersion\": 1, \"objectType\": \"tlqe-jswvtestapp:tlqeESJSDnpUser\", \"tlqe-jswvtestapp:tlqeESJSDnpUser\": { \"tlqeESNotes\": \"testNote\", \"tlqeESBranch\" : \"BBKS-Test\", \"tlqeESUsername\" : \"testsdf23s23df\" } }";
        ClientSchemaManager clientSchemaManager = PowerMockito.mock(ClientSchemaManager.class);
        String schema = SCHEMA_JSON_TEST;
        Schema schema1 = PowerMockito.mock(Schema.class);
        when(clientSchemaManager.getSchema(anyString(), anyInt())).thenReturn(Optional.ofNullable(schema1));
        when(schema1.getSchemaContent()).thenReturn(schema);
        SubTypeUtils.validateSubTypeFieldAgainstSchema(null, contextLogger, clientSchemaManager, payload)
            .test()
            .assertError(err -> err.getMessage().equals("Error: schema doesn't support subType. Primary Key: tlqe-jswvtestapp:tlqeESJSDnpUser1#Test 2222"));
    }

    @Test
    public void testMakeMappingRequestWhenTotalFieldLimitFailureErrorIsThrown() throws IOException {
        //setting limit value explicitly for creating limit exceeded error
        Settings.Builder settingsBuilder = Settings.builder();
        settingsBuilder.put("index.mapping.total_fields.limit", 100);
        Settings newSettings = settingsBuilder.build();
        UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(newSettings,
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                        ElasticsearchActionType.WRITE));
        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);
        GetSettingsResponse response = null;
        GetSettingsRequest getSettingsRequest = new GetSettingsRequest();
        getSettingsRequest.indices(BaseElasticsearchClient
                .getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE, ElasticsearchActionType.WRITE));

        response = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);
        int existing_limit = Integer.parseInt(response.getIndexToSettings().get("mutable").get("index.mapping.total_fields.limit"));

        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);
        //Add new mapping
        String mapping = "{\"properties\":{\"tlqe-jswvtestapp:tlqeESDnpTest\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest1\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest2\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest3\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest4\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest5\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest6\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest7\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest8\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest9\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest10\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}}}}";
        ElasticsearchUtils.makeMappingRequest(ESIndexTypeEnum.MUTABLE, mapping, restHighLevelClient, contextLogger);

        response = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);

        //fetch updated limit
        int updated_limit = Integer.parseInt(response.getIndexToSettings().get("mutable").get("index.mapping.total_fields.limit"));
        assert(updated_limit > existing_limit);
    }

    @Test
    public void testMakeMappingRequestWhenNestedLimitFailureErrorISThrown() throws IOException {
        //setting limit value explicitly for creating limit exceeded error
        Settings.Builder settingsBuilder = Settings.builder();
        settingsBuilder.put("index.mapping.nested_fields.limit", 2);
        Settings newSettings = settingsBuilder.build();
        UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(newSettings,
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                        ElasticsearchActionType.WRITE));
        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);
        GetSettingsResponse response = null;
        GetSettingsRequest getSettingsRequest = new GetSettingsRequest();
        getSettingsRequest.indices(BaseElasticsearchClient
                .getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE, ElasticsearchActionType.WRITE));

        response = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);
        int existing_limit = Integer.parseInt(response.getIndexToSettings().get("mutable").get("index.mapping.nested_fields.limit"));

        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);
        String mapping = "{\"properties\":{\"tlqe-jswvtestapp:tlqeESDnpTest\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest1\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest2\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest3\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest4\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest5\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest6\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest7\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest8\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest9\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest10\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}}}}";
        ElasticsearchUtils.makeMappingRequest(ESIndexTypeEnum.MUTABLE, mapping, restHighLevelClient, contextLogger);


        response = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);
        int updated_limit = Integer.parseInt(response.getIndexToSettings().get("mutable").get("index.mapping.nested_fields.limit"));
        assert(updated_limit > existing_limit);
    }

    @Test
    public void testMakeMappingResuestWhenOtherThanLimitExceededErrorISThrown() throws IOException {
        //setting limit value explicitly for creating limit exceeded error
        Settings.Builder settingsBuilder = Settings.builder();
        settingsBuilder.put("index.mapping.nested_fields.limit", 400);
        settingsBuilder.put("index.mapping.total_fields.limit", 400);
        Settings newSettings = settingsBuilder.build();
        UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(newSettings,
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                        ElasticsearchActionType.WRITE));
        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);
        String mapping = "{\"properties\":{\"tlqe-jswvtestapp:tlqeESDnpTest\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"oo\"}}}}}";
        Try<AcknowledgedResponse> res = Try.of(() -> ElasticsearchUtils.makeMappingRequest(ESIndexTypeEnum.WRITE_ONCE, mapping, restHighLevelClient, contextLogger));

        assertException(res, ElasticsearchInitializationException.class, "Cannot initialize Elasticsearch mappings");

    }

    @Test
    public void testMakeMappingRequestWhenNestedLimitFailureErrorISThrownWriteOnce() throws IOException {
        //setting limit value explicitly for creating limit exceeded error
        Settings.Builder settingsBuilder = Settings.builder();
        settingsBuilder.put("index.mapping.nested_fields.limit", 2);
        Settings newSettings = settingsBuilder.build();
        UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(newSettings,
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.WRITE_ONCE,
                        ElasticsearchActionType.WRITE));
        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);
        GetSettingsResponse response = null;
        GetSettingsRequest getSettingsRequest = new GetSettingsRequest();
        getSettingsRequest.indices(BaseElasticsearchClient
                .getIndexAliasByTypeAndAction(ESIndexTypeEnum.WRITE_ONCE, ElasticsearchActionType.WRITE));

        response = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);
        int existing_limit = Integer.parseInt(response.getIndexToSettings().values().stream().iterator().next().get("index.mapping.nested_fields.limit"));


        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);

        PutIndexTemplateRequest putIndexTemplateRequest = new PutIndexTemplateRequest("write_once_template");
        settingsBuilder.put(response.getIndexToSettings().values().stream().iterator().next());
        Alias alias = new Alias("write_once_read");
        putIndexTemplateRequest.alias(alias);
        putIndexTemplateRequest.patterns(Arrays.asList("write_once*"));
        putIndexTemplateRequest.settings(newSettings);

        restHighLevelClient
                .indices()
                .putTemplate(putIndexTemplateRequest, RequestOptions.DEFAULT);

        String mapping = "{\"properties\":{\"tlqe-jswvtestapp:tlqeESDnpTest\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest1\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest2\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest3\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest4\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest5\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest6\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest7\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest8\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest9\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest10\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}}}}";
        ElasticsearchUtils.makeMappingRequest(ESIndexTypeEnum.WRITE_ONCE, mapping, restHighLevelClient, contextLogger);

        response = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);
        int updated_limit = Integer.parseInt(response.getIndexToSettings().values().stream().iterator().next().get("index.mapping.nested_fields.limit"));
        assert(updated_limit > existing_limit);
    }

    @Test
    public void testMakeMappingRequestWhenTotalLimitFailureErrorIsThrownWriteOnce() throws IOException {
        //setting limit value explicitly for creating limit exceeded error
        Settings.Builder settingsBuilder = Settings.builder();
        settingsBuilder.put("index.mapping.total_fields.limit", 10);
        Settings newSettings = settingsBuilder.build();
        UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(newSettings,
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.WRITE_ONCE,
                        ElasticsearchActionType.WRITE));
        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);
        GetSettingsResponse response = null;
        GetSettingsRequest getSettingsRequest = new GetSettingsRequest();
        getSettingsRequest.indices(BaseElasticsearchClient
                .getIndexAliasByTypeAndAction(ESIndexTypeEnum.WRITE_ONCE, ElasticsearchActionType.WRITE));

        response = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);
        int existing_limit = Integer.parseInt(response.getIndexToSettings().values().stream().iterator().next().get("index.mapping.total_fields.limit"));

        restHighLevelClient.indices().putSettings(updateSettingsRequest,
                RequestOptions.DEFAULT);

        PutIndexTemplateRequest putIndexTemplateRequest = new PutIndexTemplateRequest("write_once_template");
        settingsBuilder.put(response.getIndexToSettings().values().stream().iterator().next());
        Alias alias = new Alias("write_once_read");
        putIndexTemplateRequest.alias(alias);
        putIndexTemplateRequest.patterns(Arrays.asList("write_once*"));
        putIndexTemplateRequest.settings(newSettings);

        restHighLevelClient
                .indices()
                .putTemplate(putIndexTemplateRequest, RequestOptions.DEFAULT);

        String mapping = "{\"properties\":{\"tlqe-jswvtestapp:tlqeESDnpTest\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest1\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest2\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest3\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest4\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest5\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest6\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest7\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest8\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest9\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}},\"tlqe-jswvtestapp:tlqeESDnpTest10\":{\"properties\":{\"tlqeESNotes\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESName\":{\"properties\":{\"tlqeESTranslations\":{\"type\":\"nested\",\"properties\":{\"tlqeESLanguage\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESValue\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESLocal\":{\"index\":false,\"store\":false,\"type\":\"text\"}}},\"tlqeESTimestamp\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"tlqeESAge\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"fkProcessNetworkId\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"tlqeESAddress\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"tlqeESLevel\":{\"index\":true,\"store\":true,\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"type\":\"text\"},\"partnerNodeId\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeESMovies\":{\"type\":\"nested\",\"properties\":{\"tlqeESYear\":{\"index\":true,\"store\":true,\"type\":\"integer\"},\"tlqeESTitle\":{\"index\":true,\"store\":true,\"type\":\"text\"}}},\"tlqeESSafetyMeasure\":{\"index\":false,\"store\":true,\"type\":\"text\"}}}}}";
        ElasticsearchUtils.makeMappingRequest(ESIndexTypeEnum.WRITE_ONCE, mapping, restHighLevelClient, contextLogger);

        response = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);
        int updated_limit = Integer.parseInt(response.getIndexToSettings().values().stream().iterator().next().get("index.mapping.total_fields.limit"));
        assert(updated_limit > existing_limit);

        GetIndexTemplatesRequest getIndexTemplatesRequest = new GetIndexTemplatesRequest("write_once_template");
        GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                .indices()
                .getIndexTemplate(getIndexTemplatesRequest, RequestOptions.DEFAULT);

        var template = getTemplatesResponse.getIndexTemplates().get(0);
        int limit_val = Integer.parseInt(template.settings().get("index.mapping.total_fields.limit"));
        assert(limit_val > existing_limit);
    }

    @Test
    public void testRevertOfCustomAttributeSubstitution() {
        String responseStringFromOS = "\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_subTypeA_ext_customAttribute\": 23";
        String afterSubstitution = ElasticsearchUtils.revertCustomAttributeSubstitution(responseStringFromOS);
        assertEquals("\"ext_customAttribute\": 23", afterSubstitution);
    }

    @Test
    public void testRevertOfCustomAttributeSubstitutionForSubtypesWithProvidername() {
        String responseStringFromOS = "\"ext_TLID_subTypeA#ext_TLID_customAttribute\": \"aValue\"";
        String afterSubstitution = ElasticsearchUtils.revertCustomAttributeSubstitution(responseStringFromOS);
        assertEquals("\"ext_TLID_customAttribute\": \"aValue\"", afterSubstitution);
    }

    @Test
    public void testRevertOfStdAttrFromCustTypeDefSubstitutionForSubtypesWithProvidername() {
        String responseStringFromOS = "\"ext_TLID_subTypeA#standardAttributeFromCustomTypeDef\": \"aValue\"";
        String afterSubstitution = ElasticsearchUtils.revertCustomAttributeSubstitution(responseStringFromOS);
        assertEquals("\"standardAttributeFromCustomTypeDef\": \"aValue\"", afterSubstitution);
    }

    @Test
    public void testRevertOfStdAttrFromCustTypeDefDontAllowValueStripOff() {
        String responseStringFromOS = "\"ext_TLID_subTypeA#standardAttributeFromCustomTypeDef\": "
                + "\"some_value_customer_Added#dont_allow_match_from_value\"";
        String afterSubstitution = ElasticsearchUtils.revertCustomAttributeSubstitution(responseStringFromOS);
        assertEquals("\"standardAttributeFromCustomTypeDef\": \"some_value_customer_Added#dont_allow_match_from_value\"",
                afterSubstitution);
    }

    @Test
    public void testRevertOfStdAttrFromCustTypeDefDontAllowValueStripOffIfColonPresent() {
        String responseStringFromOS = "\"ext_TLID_subTypeA#standardAttributeFromCustomTypeDef\": "
                + "\"some_value_customer_Added#dont_allow_match_from_value:\"";
        String afterSubstitution = ElasticsearchUtils.revertCustomAttributeSubstitution(responseStringFromOS);
        assertEquals("\"standardAttributeFromCustomTypeDef\": \"some_value_customer_Added#dont_allow_match_from_value:\"",
                afterSubstitution);
    }

    @Test
    public void testRevertOfStdAttrFromStandardTypeDef() {
        String responseStringFromOS = "\"standardAttributeFromStandardDef\": "
                + "\"some_value_customer_Added#dont_allow_match_from_value:\"";
        String afterSubstitution = ElasticsearchUtils.revertCustomAttributeSubstitution(responseStringFromOS);
        assertEquals("\"standardAttributeFromStandardDef\": \"some_value_customer_Added#dont_allow_match_from_value:\"",
                afterSubstitution);
    }

    public void assertException(Try<?> action, Class<? extends Throwable> exceptionType, String errorMessage) {
        try {
            action.get();
        } catch (Exception e1) {
            assertEquals(exceptionType, e1.getCause().getClass());
            assertTrue(e1.getCause().getMessage().contains(errorMessage));
        }
    }

    /**
     * Tests parsing a valid ES mapping and ensures expected fields are present.
     */
    @Test
    public void testParseESMapping_ValidMapping() throws InternalServerErrorException {
        String esMapping = "{ \"properties\": { \"title\": { \"type\": \"text\", \"index\": true }, " +
                "\"description\": { \"type\": \"text\", \"index\": false, \"store\": false } } }";

        Triple<String, String, Pair<Set<Pair<String, Boolean>>, Map<String, String>>> result = ElasticsearchUtils.parseESMapping(esMapping, contextLogger, false);

        assertNull("Schema name should be null", result.getLeft());
        assertTrue("Mapping fields should contain 'title'", result.getRight().getLeft().contains(Pair.of("title", true)));
        assertFalse("Mapping fields should not contain 'description'", result.getRight().getLeft().contains(Pair.of("description", true)));
    }

    /**
     * Tests ES mapping parsing with stripOffOnlyStoredFields enabled.
     * Verifies that stored-only fields are stripped off from the ES mapping but included in stored fields set.
     */
    @Test
    public void testParseESMapping_stripOffOnlyStoredFields() throws InternalServerErrorException {
        String esMapping = "{ \"properties\": { \"title\": { \"type\": \"text\", \"index\": true }, " +
                "\"description\": { \"type\": \"text\", \"index\": false, \"store\": true } } }";

        Triple<String, String, Pair<Set<Pair<String, Boolean>>, Map<String, String>>> result = ElasticsearchUtils.parseESMapping(esMapping, contextLogger, true);

        assertNull("Schema name should be null", result.getLeft());
        assertTrue("StoredFieldsSet should contain 'title'", result.getRight().getLeft().contains(Pair.of("title", true)));
        assertTrue("StoredFieldsSet should contain 'description'", result.getRight().getLeft().contains(Pair.of("description", true)));

        // Check the middle section (mapping string) contains description field
        String mappingString = result.getMiddle();
        assertNotNull("Mapping string should not be null", mappingString);
        assertTrue("ES Mapping string should contain 'title' field", mappingString.contains("title"));
        assertFalse("ES Mapping string should not contain 'description' field", mappingString.contains("description"));
    }

    /**
     * Tests that passing a null ES mapping throws a InternalServerErrorException.
     */
    @Test
    public void testParseESMapping_NullInput() {
        try {
            ElasticsearchUtils.parseESMapping(null, contextLogger, false);
            fail("Expected ElasticsearchMappingParsingException was not thrown");
        } catch (ElasticsearchMappingParsingException e) {
            assertNotNull("Exception cause should not be null", e.getCause());
            assertTrue("Cause should be InternalServerErrorException", e.getCause() instanceof ElasticsearchMappingParsingException);
            assertEquals("Exception message should match", "ES Mapping input is null or empty", e.getCause().getMessage());
        }
    }

    /**
     * Tests that passing an empty ES mapping string throws a InternalServerErrorException.
     */
    @Test
    public void testParseESMapping_EmptyInput() {
        try {
            ElasticsearchUtils.parseESMapping("", contextLogger, false);
            fail("Expected ElasticsearchMappingParsingException was not thrown");
        } catch (ElasticsearchMappingParsingException e) {
            assertNotNull("Exception cause should not be null", e.getCause());
            assertTrue("Cause should be InternalServerErrorException", e.getCause() instanceof ElasticsearchMappingParsingException);
            assertEquals("Exception message should match", "ES Mapping input is null or empty", e.getCause().getMessage());
        }
    }

    /**
     * Tests that a missing "properties" field in the ES mapping throws a InternalServerErrorException.
     */
    @Test
    public void testParseESMapping_MissingPropertiesField() {
        try {
            String esMapping = "{ \"mappings\": {} }"; // No "properties" field
            ElasticsearchUtils.parseESMapping(esMapping, contextLogger, false);
            fail("Expected ElasticsearchMappingParsingException was not thrown");
        } catch (ElasticsearchMappingParsingException e) {
            assertNotNull("Exception cause should not be null", e.getCause());
            assertTrue("Cause should be InternalServerErrorException", e.getCause() instanceof ElasticsearchMappingParsingException);
            assertEquals("Exception message should match", "Invalid ES Mapping: Missing 'properties' field", e.getCause().getMessage());
        }
    }

    /**
     * Tests parsing an ES mapping containing nested fields and verifies positive field hierarchy.
     */
    @Test
    public void testParseESMapping_NestedFields_Positive() {
        String esMapping = "{ \"properties\": { \"parent\": { \"properties\": { \"child\": { \"type\": \"keyword\", \"store\": true } } } } }";

        Triple<String, String, Pair<Set<Pair<String, Boolean>>, Map<String, String>>> result = ElasticsearchUtils.parseESMapping(esMapping, contextLogger, false);

        assertTrue("Mapping fields should contain 'parent.child'", result.getRight().getLeft().contains(Pair.of("parent.child", true)));
    }

    /**
     * Tests parsing an ES mapping containing nested fields and verifies negative field hierarchy.
     */
    @Test
    public void testParseESMapping_NestedFields_Negative() {
        String esMapping = "{ \"properties\": { \"parent\": { \"properties\": { \"child\": { \"type\": \"keyword\", \"index\": false, \"store\": false } } } } }";

        Triple<String, String, Pair<Set<Pair<String, Boolean>>, Map<String, String>>> result = ElasticsearchUtils.parseESMapping(esMapping, contextLogger, false);


        assertTrue("Mapping fields should contain 'parent.child'", result.getRight().getLeft().contains(Pair.of("parent.child", false)));
    }

    /**
     * Test applying OpenSearch policy to the latest index which is pointed by the write alias. After applying it, the ISM explain API on the index
     * should point to the correct policy and the auto_manage should not appear on the index's settings
     */
    @Test
    public void testApplyPolicy() throws IOException {
        var componentType = "policy_no_uw";
        var writeAlias = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_write";
        var policyName = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_" + componentType;
        ElasticsearchIndexUtils.applyPolicyOnIndex(elasticsearchEndpoint, ESIndexTypeEnum.WRITE_ONCE, "policy_no_uw");

        GetAliasesRequest getAliasesRequest = new GetAliasesRequest();
        getAliasesRequest.aliases(writeAlias);
        var getAliasResponse = restHighLevelClient.indices().getAlias(getAliasesRequest, RequestOptions.DEFAULT);
        var indexName = getAliasResponse.getAliases().keySet().iterator().next();

        GetSettingsRequest getSettingsRequest = new GetSettingsRequest();
        getSettingsRequest.indices(indexName);

        var setting = restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT).getIndexToSettings()
                .values().stream().iterator().next();
        assertNull(setting.get("index.plugins.index_state_management.auto_manage"));

        var ismExplainUrl = elasticsearchEndpoint + "/_plugins/_ism/explain/" + writeAlias;
        Request ismExplainRequest = new Request("GET", ismExplainUrl);
        Response ismExplainResponse = restHighLevelClient.getLowLevelClient().performRequest(ismExplainRequest);
        JsonObject ismExplainJson = JsonObject.fromJson(EntityUtils.toString(ismExplainResponse.getEntity())).get();

        assertEquals(policyName, ismExplainJson.getJsonObject(indexName).getString("index.plugins.index_state_management.policy_id"));
    }
}