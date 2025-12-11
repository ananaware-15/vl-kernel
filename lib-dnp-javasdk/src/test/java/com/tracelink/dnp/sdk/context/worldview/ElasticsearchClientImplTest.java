package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchValidationException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.core.rest.RestStatus;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.opensearch.testcontainers.OpensearchContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.InputStream;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_DOCKER_IMAGE;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_PASSWORD;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_USERNAME;
import static com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest.readCSVIntoElasticsearchData;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * Tests for the {@link ElasticsearchClientImpl} class
 */
@Ignore
public class ElasticsearchClientImplTest {

    private static ElasticsearchClientImpl elasticsearchClient;
    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static ClientSchemaManager clientSchemaManager;
    private static SolutionClient solutionClient;
    private static String ownerId = "prometheus";
    private static String appName = "ESClientApp-Tester";
    private static String dataspace = "default";
    private final String compartmentPrefix = ownerId + "_" + appName + "_" + dataspace + "_";

    private static final String defaultAppName = "ESClientAppRx-Tester";
    private static final String defaultDataspace = "default";
    private static final String defaultOwnerId = "00000000-0000-0000-0000-000000000000";
    private static final String defaultContextualOwnerId = "contextualOwnerId";
    private static final String defaultPartnerNetworkNodeId = "partnerNetworkNodeId1";
    private static final String defaultProcessNetworkId = "processNetworkId1";
    private static final String defaultSolutionId = "defaultSolutionId";

    public static List<String> schemas = List.of(
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpPlayer.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/additional_schemas/dnpPlayer.schemaVersion2.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpCity.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike.schema.json"));


    @BeforeClass
    public static void startContainers() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticsearchClientImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        OpensearchContainer container = new OpensearchContainer(DockerImageName.parse(ELASTICSEARCH_DOCKER_IMAGE));
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        RestHighLevelClient restHighLevelClient = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);

        // Create elasticsearch indices
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE, null, shouldPushISMPolicyAndUltrawarmEnabled);

        //create the module context
        moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientImpl.class, moduleContext);


        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);

        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                true,
                Sets.newHashSet(),
                contextLogger,
                true
        );

        clientSchemaManager = new ClientSchemaManager(SchemaType.ELASTICSEARCH);

        TestUtils.setupMicrometerMetrics();

        // init metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ElasticsearchClientImpl.class, ModuleContext.builder().build());

        solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id())
                .thenReturn(defaultSolutionId);

        elasticsearchClient = PowerMockito.spy(new ElasticsearchClientImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeadersMock),
                clientSchemaManager,
                wvAccessControls,
                restHighLevelClient,
                worldviewMetricRegistry,
                Mockito.mock(RedisClient.class),
                solutionClient));

        mockCustomizationFromRedis(elasticsearchClient);

        String payloadToBeDeleted = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer1.data.json");
        String payloadToBeSearched1 = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer2.data.json");
        String payloadToBeSearched2 = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer3.data.json");

        List<String> payload = Arrays.asList(payloadToBeDeleted, payloadToBeSearched1, payloadToBeSearched2);
        Try<BulkResponse> response = elasticsearchClient.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, response.get().status().getStatus());

        //Sleep for 1 sec to ensure that the indexing is done
        Thread.sleep(1000);
    }

    public static void mockCustomizationFromRedis(ElasticsearchClientImpl esClient) throws Exception {
        PowerMockito.doAnswer(invocation -> {
            TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
            String schemaId = invocation.getArgument(1);
            org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper mapper = new org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper();
            List<String> schemasMatched = new ArrayList<>();
            for (String schemaStr : schemas) {
                org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode schema = mapper.readTree(schemaStr);
                if (schema.get(JsonAttributes.OBJECT_TYPE).asText().equals(schemaId.split(".json")[0])) {
                    schemasMatched.add(schemaStr);
                }
            }
            if (schemasMatched.size() > 0) {
                List<SchemaRegistryInfo> schemaRegistryInfoList = clientSchemaManager.toRegistryInfoList(schemasMatched).get();
                clientSchemaManager.loadSchema(schemaRegistryInfoList);
                customization.setSchemaRegistryInfo(schemaRegistryInfoList.get(0));
            }
            return Single.just(customization);
        }).when((BaseWorldviewClient) esClient, "getNoOpsLatestCustomizationFromRedis", anyString(), anyString());
    }

    @Test
    public void testValidateWithValidDocuments() {
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClient
                    .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testValidateWithValidCity() {
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCity.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClient
                    .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testIndexWithValidCity() {
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCity.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClient
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals(0, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateWithBothGoodAndBad() {
        // load a user object from a local json file
        String badDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.bad.data.json");
        // JsonNode badData = Json.decodeValue(userDataStr, JsonNode.class).get();

        String goodDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.data.json");
        // JsonNode goodData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(goodDataStr);
        docs.add(badDataStr);

        Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClient
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateWithInvalidDocuments() {
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.bad.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClient
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testIndexCityData() throws Exception {
        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("elasticsearch/data/ma_cities.csv");
        List<JsonNode> docx = readCSVIntoElasticsearchData(num_to_index, in, "tlqe:dnpCity");
        List<String> docs = docx.stream().map(JsonNode::toString).collect(Collectors.toList());


        Try<BulkResponse> response = elasticsearchClient.index(ESIndexTypeEnum.MUTABLE, docs);
        BulkResponse bulkResponse = response.get();

        Assert.assertNotNull(bulkResponse);
        Assert.assertFalse(bulkResponse.hasFailures());
        Assert.assertEquals(bulkResponse.getItems().length,num_to_index);

        for (BulkItemResponse bulkItemResponse : bulkResponse) {
            BulkItemResponse.Failure failure =
                    bulkItemResponse.getFailure();
            System.out.println(bulkItemResponse.getFailureMessage());
            System.out.println(bulkItemResponse.getOpType());
            System.out.println(bulkItemResponse.status());
            System.out.println(bulkItemResponse.getResponse());
        }
        System.out.println(Thread.currentThread().getName() + " " + LocalDateTime.now());
    }

    @Test
    public void testIndexCityDataWithBadData() throws Exception {
        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("elasticsearch/data/ma_cities.csv");
        List<JsonNode> docx = readCSVIntoElasticsearchData(num_to_index, in, "tlqe:dnpCity");
        List<String> docs = docx.stream().map(i -> i.toString()).collect(Collectors.toList());

        //misformat item by replacing ," with ,'
        String BAD_JSON = ",'";
        docs.set(4, docs.get(4).replace(",\"", BAD_JSON));

        Try<BulkResponse> response = elasticsearchClient.index(ESIndexTypeEnum.MUTABLE, docs);

        final Throwable[] errs = {null};
        response.onFailure(
                e -> {
                    contextLogger.error("call to index failed", e);
                    errs[0] = e;
                });

        Assert.assertNotNull("Exception expected, but not received", errs[0]);
        assert errs[0] instanceof ElasticsearchValidationException;
        ElasticsearchValidationException exc = (ElasticsearchValidationException) errs[0];
        Assert.assertNotNull(exc.getFailedItems());
        Assert.assertTrue(exc.getFailedItems().get(0).getInputToValidate().contains(BAD_JSON));
        Assert.assertTrue(exc.getFailedItems().get(0).getResult().getCause().getMessage()
                .startsWith("Failed to convert"));
    }

    @Test
    public void testSearch() {
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClient.search(ESIndexTypeEnum.MUTABLE, queryObject).get();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testSearchFailedWhenWildCardDisabled() {
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "*Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, false)
                .build();
        Try<SearchResponse> searchResponseTry = elasticsearchClient.search(ESIndexTypeEnum.MUTABLE, queryObject);
        Throwable ex = searchResponseTry.onFailure(e -> contextLogger.info(e.getMessage())).getCause();
        assert ex instanceof OpenSearchStatusException;

    }

    @Test
    public void testSearchWithNonExistingSchema() {
        QueryObject queryObject = QueryObject.builder(
                "random-schema",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClient.search(ESIndexTypeEnum.MUTABLE, queryObject).get();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testSearchWithNoMatchingQueryString() {
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "random query string")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClient.search(ESIndexTypeEnum.MUTABLE, queryObject).get();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test(expected = ClassCastException.class)
    public void testSearchWithIncorrectQueryStringParam() {
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, "incorrect_type")
                .build();
        SearchResponse searchResponse = elasticsearchClient.search(ESIndexTypeEnum.MUTABLE, queryObject).get();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testDelete() {
        BulkResponse deleteReponse = elasticsearchClient
                .delete(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "dnpPlayer_00001"))
                .get();

        Assert.assertEquals(RestStatus.OK,deleteReponse.getItems()[0].status());
    }

    @Test
    public void testDeleteNonExistingDocument() {
        BulkResponse deleteReponse = elasticsearchClient
                .delete(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "random_id"))
                .get();

        Assert.assertEquals(RestStatus.NOT_FOUND,deleteReponse.getItems()[0].status());
    }
}
