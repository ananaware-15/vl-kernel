package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchValidationException;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.indices.CreateIndexRequest;
import org.elasticsearch.index.reindex.BulkByScrollResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.aggregations.metrics.Avg;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.BDDMockito;
import org.mockito.Mockito;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.AfterClass;
import org.junit.Test;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.internal.WhiteboxImpl;
import org.testcontainers.elasticsearch.ElasticsearchContainer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.HashMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests for the {@link ElasticsearchClientRxImpl} class
 */
//@Ignore
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class})
public class ElasticsearchClientRxImplTest {

    @Rule
    public final TestName name = new TestName();

    public static final String ELASTICSEARCH_DOCKER_IMAGE = "docker.elastic.co/elasticsearch/elasticsearch:7.4.0";
    public static final String ELASTICSEARCH_USERNAME = "elastic";
    public static final String ELASTICSEARCH_PASSWORD = "changeme";

    private static org.elasticsearch.client.RestHighLevelClient restHighLevelClient;
    private static io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient restHighLevelClientRx;
    private static ElasticsearchClientRxImpl elasticsearchClientRx;
    private static ContextLogger contextLogger;
    private static final Vertx vertx = Vertx.vertx();
    private static SchemaValidator schemaValidator;

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticsearchClientRxImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        ElasticsearchContainer container = new ElasticsearchContainer(ELASTICSEARCH_DOCKER_IMAGE);
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new org.elasticsearch.client.RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        // Create elasticsearch indices
        CreateIndexRequest createMutableIndexRequest =
                new CreateIndexRequest(BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE));
        CreateIndexRequest createWriteOnceIndexRequest =
                new CreateIndexRequest(BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE));
        restHighLevelClient.indices().create(createMutableIndexRequest, RequestOptions.DEFAULT);
        restHighLevelClient.indices().create(createWriteOnceIndexRequest, RequestOptions.DEFAULT);

        schemaValidator = loadSchemaValidator();

        //create the module context
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);

        restHighLevelClientRx = io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient
                .create(vertx, RestClient.builder(
                        HttpHost.create(container.getHttpHostAddress())));

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        String appName = "ESClientAppRx-Tester";
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        String dataspace = "default";
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        String ownerId = "prometheus";
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        WvAccessControls wvAccessControlsMock = Mockito.mock(WvAccessControls.class);

        elasticsearchClientRx = new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                schemaValidator,
                wvAccessControlsMock,
                restHighLevelClientRx,
                restHighLevelClient);

        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext,contextLogger))
                .willReturn(Mockito.mock(AwsHub.class));
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        ClientFactory clientFactoryMock = new ElasticsearchClientFactory(contextLogger, DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext, vertx, wvAccessControlsMock);

        WhiteboxImpl.invokeMethod(clientFactoryMock, "loadElasticsearchMapping", restHighLevelClient);

        String payloadToBeDeleted = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer1.data.json");
        String payloadToBeSearched1 = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer2.data.json");
        String payloadToBeSearched2 = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer3.data.json");

        List<String> payload = Arrays.asList(payloadToBeDeleted, payloadToBeSearched1, payloadToBeSearched2);
        Single<BulkResponse> response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, response.blockingGet().status().getStatus());

        //Sleep for 1 sec to ensure that the indexing is done
        Thread.sleep(1000);
    }


    @AfterClass
    public static void after() {
        vertx.close();
    }

    public static List<JsonNode> readCSVIntoElasticsearchData(int max,
                                                              InputStream csvStream,
                                                              String schemaId) throws Exception {
        int limit = (max < 1 ? 999999 : max);
        Pattern pattern = Pattern.compile("\",\"");
        List<JsonNode> docs = new ArrayList<>();

        try (BufferedReader in = new BufferedReader(new InputStreamReader(csvStream))) {
            in.lines().skip(1).limit(limit).map(pattern::split).forEach(a -> {
                Map<String, Object> doc = new HashMap<>();

                doc.put("schemaId", schemaId);
                doc.put("objectType", schemaId);
                doc.put("objectTypeSchemaVersion", 1);
                Map<String, Object> data = new HashMap<>();
                data.put("id", a[0].replace("\"", ""));
                data.put("city", a[1].replace("\"", ""));
                String[] fn = a[2].replace("\"", "").split(",");
                String state = fn[Math.max(fn.length - 2, 0)];
                data.put("state", state);
                data.put("zip", a[3].replace("\"", ""));
                doc.put(schemaId, data);
                ObjectMapper mapper = new ObjectMapper();
                JsonNode jsonNode = mapper.valueToTree(doc);
                docs.add(jsonNode);
                System.out.println(doc.get(schemaId));
            });
            return docs;
        }
    }

    public static SchemaValidator loadSchemaValidator() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator();
        List<String> schemas = new ArrayList<>();

        // load the schemas for these tests
        String playerSchemaStr = ResourceUtils.loadResource("/elasticsearch/schemas/dnpPlayer.schema.json");
        String playerVersion2SchemaStr = ResourceUtils.loadResource(
                "/elasticsearch/additional_schemas/dnpPlayer.schemaVersion2.schema.json");
        String citySchemaStr = ResourceUtils.loadResource("/elasticsearch/schemas/dnpCity.schema.json");
        String dnpUserSchemaStr = ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser.schema.json");
        String dnpHikeSchemaStr = ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike.schema.json");
        String dnpNoMappingSchemaStr = ResourceUtils.loadResource(
                "/elasticsearch/schemas/dnpNoMapping.schema.json");
        schemas.add(playerSchemaStr);
        schemas.add(citySchemaStr);
        schemas.add(dnpUserSchemaStr);
        schemas.add(dnpHikeSchemaStr);
        schemas.add(dnpNoMappingSchemaStr);

        schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(schemas).get());
        schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(List.of(playerVersion2SchemaStr)).get());
        return schemaValidator;
    }

    @Test
    public void testValidateWithValidDocuments() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClientRx
                    .validateDocs(docs, DocWriteRequest.OpType.INDEX)
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testValidateWithValidCity() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCity.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClientRx
                    .validateDocs(docs, DocWriteRequest.OpType.INDEX)
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testIndexWithValidCity() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCity.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals(0, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateWithBothGoodAndBad() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String badDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.bad.data.json");
        // JsonNode badData = Json.decodeValue(userDataStr, JsonNode.class).get();

        String goodDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.data.json");
        // JsonNode goodData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(goodDataStr);
        docs.add(badDataStr);

        Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateWithInvalidDocuments() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.bad.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateDocumentWithMissingSchemaVersion() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.missing_schemaVersion.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
        try {
            results.get(Boolean.FALSE).get(0).getResult().get();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof NoSuchFieldException);
            assertTrue(e.getCause().getMessage().contains("objectTypeSchemaVersion"));
        }
    }

    @Test
    public void testValidateDocumentWithInvalidSchemaId() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.invalid_schemaId.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = elasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testIndexCityData() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("elasticsearch/data/ma_cities.csv");
        List<JsonNode> docx = readCSVIntoElasticsearchData(num_to_index, in, "dnpCity");
        List<String> docs = docx.stream().map(JsonNode::toString).collect(Collectors.toList());
        System.out.println(docs.get(0));

        Single<BulkResponse> response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, docs);
        BulkResponse bulkResponse = response.blockingGet();

        Assert.assertNotNull(bulkResponse);
        Assert.assertFalse(bulkResponse.hasFailures());
        Assert.assertEquals(bulkResponse.getItems().length, num_to_index);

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
        System.out.println("***** " + name.getMethodName() + " *****");
        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("elasticsearch/data/ma_cities.csv");
        List<JsonNode> docx = readCSVIntoElasticsearchData(num_to_index, in, "dnpCity");
        List<String> docs = docx.stream().map(JsonNode::toString).collect(Collectors.toList());

        //misformat item by replacing ," with ,'
        String BAD_JSON = ",'";
        docs.set(4, docs.get(4).replace(",\"", BAD_JSON));

        Single<BulkResponse> response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, docs);

        final BulkResponse[] bulkResponse = {null};
        final Throwable[] errs = {null};
        response.subscribe(br -> {
                    bulkResponse[0] = br;
                    Arrays.stream(br.getItems()).forEach(System.out::println);
                },
                e -> {
                    contextLogger.error("call to index failed", e);
                    errs[0] = e;
                });

        Assert.assertNotNull("Exception expected, but not received", errs[0]);
        assert errs[0] instanceof ElasticsearchValidationException;
        ElasticsearchValidationException exc = (ElasticsearchValidationException) errs[0].getCause();
        Assert.assertNotNull(exc.getFailedItems());
        assertTrue(exc.getFailedItems().get(0).getInputToValidate().contains(BAD_JSON));
        assertTrue(exc.getFailedItems().get(0).getResult().getCause().getMessage()
                .startsWith("Failed to convert"));

    }

    @Test
    public void testSearch() {
        System.out.println("***** " + name.getMethodName() + " *****");
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testSearchWithPagination() {
        System.out.println("***** " + name.getMethodName() + " *****");
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(0)
                .withResultSize(1)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getHits().length);

        QueryObject queryObject2 = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(1)
                .withResultSize(1)
                .build();

        SearchResponse searchResponse2 = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject2).blockingGet();
        assertEquals(1, searchResponse2.getHits().getHits().length);

        QueryObject queryObject3 = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(0)
                .withResultSize(3)
                .build();
        SearchResponse searchResponse3 = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject3).blockingGet();
        assertEquals(2, searchResponse3.getHits().getHits().length);
    }

    @Test
    public void testSearchWithAggregation() {
        System.out.println("***** " + name.getMethodName() + " *****");
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .withAggregationQuery("{\"aggs\": {\"avg_age\":{\"avg\":{\"field\":\"dnpPlayer.age\"}}}}")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        Avg agg = searchResponse.getAggregations().get("avg_age");
        assertEquals(38.5, agg.getValue(), 0);
    }

    @Test(expected = ElasticsearchStatusException.class)
    public void testSearchFailedWhenWildCardDisabled() {
        System.out.println("***** " + name.getMethodName() + " *****");
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "*Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, false)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
    }

    @Test
    public void testSearchWithNonExistingSchema() {
        System.out.println("***** " + name.getMethodName() + " *****");
        QueryObject queryObject = QueryObject.builder(
                "random-schema",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testSearchWithNoMatchingQueryString() {
        System.out.println("***** " + name.getMethodName() + " *****");
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "random query string")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test(expected = ClassCastException.class)
    public void testSearchWithIncorrectQueryStringParam() {
        System.out.println("***** " + name.getMethodName() + " *****");
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, "incorrect_type")
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testSearchNestedDataType() throws Exception{
        System.out.println("***** " + name.getMethodName() + " *****");

        String dnpUser1Data = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        String dnpUser2Data = ResourceUtils.loadResource("/elasticsearch/data/dnpUser2.data.json");
        List<String> payload = List.of(dnpUser1Data, dnpUser2Data);

        Single<BulkResponse> indexResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        Thread.sleep(1000);

        QueryObject comboQueryObject = QueryObject.builder(
                "dnpUser",
                "john",
                Map.of("dnpUser.hobbies", "court"))
                .build();
        SearchResponse comboQueryResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, comboQueryObject).blockingGet();
        System.out.println(comboQueryResponse.getHits().getHits()[0].getSourceAsString());
        assertEquals(1, comboQueryResponse.getHits().getTotalHits().value);

        QueryObject singleMatchNestedQueryObject = QueryObject.builder(
                "dnpUser",
                Map.of("dnpUser.hobbies", "basketball AND court"))
                .build();
        SearchResponse singleMatchNestedQueryResponse = elasticsearchClientRx.search(
                ESIndexTypeEnum.MUTABLE,
                singleMatchNestedQueryObject)
                .blockingGet();
        assertEquals(1, singleMatchNestedQueryResponse.getHits().getTotalHits().value);

        QueryObject multipleMatchesNestedQueryObject = QueryObject.builder(
                "dnpUser",
                Map.of("dnpUser.hobbies", "court"))
                .build();
        SearchResponse multipleMatchesNestedQueryResponse = elasticsearchClientRx.search(
                ESIndexTypeEnum.MUTABLE,
                multipleMatchesNestedQueryObject)
                .blockingGet();
        assertEquals(2, multipleMatchesNestedQueryResponse.getHits().getTotalHits().value);

        QueryObject multilevelMatchesNestedQueryObject = QueryObject.builder(
                "dnpUser",
                Map.of("dnpUser.hobbies.organization", "NBA OR NCAA"))
                .build();
        SearchResponse multilevelMatchesNestedQueryResponse = elasticsearchClientRx.search(
                ESIndexTypeEnum.MUTABLE,
                multilevelMatchesNestedQueryObject)
                .blockingGet();
        assertEquals(1, multilevelMatchesNestedQueryResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testGet() {
        System.out.println("***** " + name.getMethodName() + " *****");
        MultiGetResponse getResponse = elasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of("dnpPlayer00002", "dnpPlayer00003"))
                .blockingGet();
        Assert.assertEquals(1, getResponse.getResponses()[0].getResponse().getSourceAsMap().get("objectTypeSchemaVersion"));
        Assert.assertTrue(getResponse.getResponses()[0].getResponse().isExists());
        Assert.assertTrue(getResponse.getResponses()[1].getResponse().isExists());
        Assert.assertEquals(2, getResponse.getResponses().length);
    }

    @Test
    public void testGetNonExistingDocument() {
        System.out.println("***** " + name.getMethodName() + " *****");
        MultiGetResponse getResponse = elasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of("dnpPlayerDummy1", "dnpPlayerDummy2"))
                .blockingGet();
        Assert.assertFalse(getResponse.getResponses()[0].getResponse().isExists());
        Assert.assertFalse(getResponse.getResponses()[1].getResponse().isExists());
        Assert.assertEquals(2, getResponse.getResponses().length);
    }

    @Test
    public void testDelete() {
        System.out.println("***** " + name.getMethodName() + " *****");
        BulkResponse deleteResponse = deleteDocument(List.of("dnpPlayer00001"));
        Assert.assertEquals(RestStatus.OK, deleteResponse.getItems()[0].status());
    }

    @Test
    public void testDeleteNonExistingDocument() {
        System.out.println("***** " + name.getMethodName() + " *****");
        BulkResponse deleteReponse = deleteDocument(List.of("random_id"));
        Assert.assertEquals(RestStatus.NOT_FOUND, deleteReponse.getItems()[0].status());
    }

    @Test
    public void testIndexDocument() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Step #1: Index documents
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> indexResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        System.out.println(indexResponse.blockingGet().getItems()[0].getResponse().toString());
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        assertEquals("dnpUser123", indexResponse.blockingGet().getItems()[0].getResponse().getId());
        Thread.sleep(3000);

        // Step #2: Get documents count
        Request countRequest = new Request("GET",
                BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE) + "/_count");
        Response countResponse = restHighLevelClient.getLowLevelClient().performRequest(countRequest);
        System.out.println("***** Number of indexed documents: " + EntityUtils.toString(countResponse.getEntity()));

        // Step #3: Get dnpUser document
        Request getRequest = new Request("GET",
                BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE) + "/_doc/dnpUser123");
        Response getResponse = restHighLevelClient.getLowLevelClient().performRequest(getRequest);
        System.out.println("***** dnpUser indexed document *********");
        printPrettyJson(EntityUtils.toString(getResponse.getEntity()));

        // Step #4: Search dnpUser documents
        QueryObject dnpUserQueryObject = QueryObject.builder(
                "dnpUser",
                "john")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse dnpUserSearchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, dnpUserQueryObject).blockingGet();
        assertEquals(1, dnpUserSearchResponse.getHits().getTotalHits().value);
        System.out.println("***** dnpUser search result *********");
        printPrettyJson(dnpUserSearchResponse.getHits().getAt(0).getSourceAsString());

        // Step #5: Search documents with invalid schema param
        QueryObject dnpQueryObject = QueryObject.builder(
                "dnp",
                "pulpit")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse dnpSearchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, dnpQueryObject).blockingGet();
        assertEquals(0, dnpSearchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testIndexDocumentWithNoMapping() {
        System.out.println("***** " + name.getMethodName() + " *****");

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpNoMapping.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> indexResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        assertTrue(indexResponse.blockingGet().getItems()[0].getFailure().getMessage()
                .contains("dynamic introduction of [dnpNoMapping] within [_doc] is not allowed"));
    }

    @Test
    public void testIndexDocumentWithNoSchema() {
        System.out.println("***** " + name.getMethodName() + " *****");

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpNoSchema.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> indexResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        try{
            indexResponse.blockingGet().status().getStatus();
        } catch (Exception e1) {
            if (e1.getCause() instanceof ElasticsearchValidationException) {
                try {
                    ((ElasticsearchValidationException) e1.getCause())
                            .getFailedItems().get(0).getResult().get();
                } catch (Exception e2) {
                    assertTrue(e2.getCause() instanceof Exception);
                    assertTrue(e2.getCause().getMessage().contains("SchemaManager: invalid input: schema is null"));
                }

            }
        }

    }

    @Test
    public void testIndexDocumentWithMissingId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Step #1: Index documents
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.missing_id.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> indexResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        String docId = indexResponse.blockingGet().getItems()[0].getResponse().getId();
        Thread.sleep(3000);

        Request getRequest = new Request("GET",
                BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE) + "/_doc/" + docId);
        Response getResponse = restHighLevelClient.getLowLevelClient().performRequest(getRequest);
        JsonObject dnpUser = JsonObject.fromJson(EntityUtils.toString(getResponse.getEntity())).get();
        assertEquals(docId, dnpUser.getString("_id"));
    }

    @Test
    public void testUpdateExistingDocumentWithIndex() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        testUpdateDocument(DocWriteRequest.OpType.INDEX);
    }

    @Test
    public void testCreateAnExistingDocumentShouldReturnConflict() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Step #1: Index documents
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> indexResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        Thread.sleep(3000);

        Single<BulkResponse> createResponse = elasticsearchClientRx.create(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, createResponse.blockingGet().status().getStatus());
        assertEquals(RestStatus.CONFLICT, createResponse.blockingGet().getItems()[0].getFailure().getStatus());
    }

    @Test
    public void testIndexWithOlderSchemaVersion() {
        System.out.println("***** " + name.getMethodName() + " *****");
        indexOrUpdateWithAndOlderSchemaVersion(DocWriteRequest.OpType.INDEX);
    }

    @Test
    public void testUpdateWithOlderSchemaVersion() {
        System.out.println("***** " + name.getMethodName() + " *****");
        indexOrUpdateWithAndOlderSchemaVersion(DocWriteRequest.OpType.UPDATE);
    }

    private void indexOrUpdateWithAndOlderSchemaVersion(DocWriteRequest.OpType opType) {
        deleteDocument(List.of("dnpPlayer00004"));

        String payloadDnpPlayer4 = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion2.data.json");
        List<String> payload = Collections.singletonList(payloadDnpPlayer4);

        Single<BulkResponse> response;
        if (opType == DocWriteRequest.OpType.INDEX) {
            response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        } else {
            response = elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payload);
        }
        assertEquals(200, response.blockingGet().status().getStatus());

        try {
            // Upload doc with an older schemaVersion
            String payloadDnpPlayer4Old = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion1.data.json");
            List<String> payloadOld = Collections.singletonList(payloadDnpPlayer4Old);
            if (opType == DocWriteRequest.OpType.INDEX) {
                elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payloadOld).blockingGet();
            } else {
                elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payloadOld).blockingGet();
            }
        } catch (Exception e1) {
            if (e1.getCause() instanceof ElasticsearchValidationException) {
                try {
                    ((ElasticsearchValidationException) e1.getCause())
                            .getFailedItems().get(0).getResult().get();
                } catch (Exception e2) {
                    assertTrue(e2.getCause() instanceof BadRequestException);
                    assertTrue(e2.getCause().getMessage().contains("Invalid objectTypeSchemaVersion=1"));
                }

            }
        }
    }

    @Test
    public void testIndexWithNewerSchemaVersion() {
        System.out.println("***** " + name.getMethodName() + " *****");
        indexOrUpdateWithAndNewerSchemaVersion(DocWriteRequest.OpType.INDEX);
    }

    @Test
    public void testUpdateWithNewerSchemaVersion() {
        System.out.println("***** " + name.getMethodName() + " *****");
        indexOrUpdateWithAndNewerSchemaVersion(DocWriteRequest.OpType.UPDATE);
    }

    private void indexOrUpdateWithAndNewerSchemaVersion(DocWriteRequest.OpType opType) {
        deleteDocument(List.of("dnpPlayer00004"));

        String payloadDnpPlayer4 = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion1.data.json");
        List<String> payload = Collections.singletonList(payloadDnpPlayer4);

        Single<BulkResponse> response;
        if (opType == DocWriteRequest.OpType.INDEX) {
            response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        } else {
            response = elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payload);
        }
        assertEquals(200, response.blockingGet().status().getStatus());

        // Upload doc with a newer schemaVersion
        String payloadDnpPlayer4New = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion2.data.json");
        List<String> payloadNew = Collections.singletonList(payloadDnpPlayer4New);
        Single<BulkResponse> newResponse;
        if (opType == DocWriteRequest.OpType.INDEX) {
            newResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payloadNew);
        } else {
            newResponse = elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payloadNew);
        }
        assertEquals(200, newResponse.blockingGet().status().getStatus());

    }

    @Test
    public void testUpdateWithMissingId() {
        System.out.println("***** " + name.getMethodName() + " *****");

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.missing_id.data.json");
        List<String> payload = List.of(dnpUserData);
        try {
            BulkResponse updateResponse = elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payload).blockingGet();
        } catch (Exception e1) {
            if (e1.getCause() instanceof ElasticsearchValidationException) {
                try {
                    ((ElasticsearchValidationException) e1.getCause())
                            .getFailedItems().get(0).getResult().get();
                } catch (Exception e2) {
                    assertTrue(e2.getCause() instanceof NoSuchFieldException);
                    assertTrue(e2.getCause().getMessage()
                            .contains("field id not found, required for elasticsearch update operation"));
                }

            }
        }

    }

    @Test
    public void testUpdateExistingDocument() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        testUpdateDocument(DocWriteRequest.OpType.UPDATE);
    }

    @Test
    public void testUpdateNonExistingDocumentShouldReturnNotFound() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Step #1: Delete documents to ensure document is not indexed
        String dnpUserKey = "dnpUser123";
        List<String> key = List.of(dnpUserKey);

        Single<BulkResponse> deleteResponse = elasticsearchClientRx.delete(ESIndexTypeEnum.MUTABLE, key);
        assertEquals(200, deleteResponse.blockingGet().status().getStatus());
        Thread.sleep(3000);

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> updateResponse = elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, updateResponse.blockingGet().status().getStatus());
        assertEquals(RestStatus.NOT_FOUND, updateResponse.blockingGet().getItems()[0].getFailure().getStatus());
    }

    @Test
    public void testDeleteByApp() throws InterruptedException {
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        String appName = "deleteByApp";
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        String dataspace = "deleteByApp";
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        String ownerId = "prometheus";
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        WvAccessControls wvAccessControlsMock = Mockito.mock(WvAccessControls.class);

        ElasticsearchClientRxImpl elasticsearchClientRx = new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                schemaValidator,
                wvAccessControlsMock,
                restHighLevelClientRx,
                restHighLevelClient);

        String payloadToBeDeleted1 = ResourceUtils.loadResource("/elasticsearch/data/dnpHike1.data.json");
        String payloadToBeDeleted2 = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2.data.json");
        List<String> payload = Arrays.asList(payloadToBeDeleted1, payloadToBeDeleted2);
        Single<BulkResponse> response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, response.blockingGet().status().getStatus());

        //Sleep for 1 sec to ensure that the indexing is done
        Thread.sleep(1000);

        MultiGetResponse getResponse = elasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of("dnpHike123", "dnpHike456")).blockingGet();
        Assert.assertEquals(2, getResponse.getResponses().length);
        Arrays.stream(getResponse.getResponses())
                .filter(resp -> resp.getId().equals("dnpHike123"))
                .forEach(existedDoc -> Assert.assertTrue(existedDoc.getResponse().isExists()));
        Arrays.stream(getResponse.getResponses())
                .filter(resp -> resp.getId().equals("dnpHike456"))
                .forEach(existedDoc -> Assert.assertTrue(existedDoc.getResponse().isExists()));

        QueryObject queryObject = QueryObject.builder(
                "dnpHike", "appName:deleteByApp").build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        BulkByScrollResponse deleteResponse = elasticsearchClientRx.deleteByApp(ESIndexTypeEnum.MUTABLE).blockingGet();
        Assert.assertEquals(2, deleteResponse.getDeleted());
    }

    @Test
    public void testDeleteByDataspace() throws InterruptedException {
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        String appName = "deleteByDataspace";
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        String dataspace = "deleteByDataspace";
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        String ownerId = "prometheus";
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        WvAccessControls wvAccessControlsMock = Mockito.mock(WvAccessControls.class);

        ElasticsearchClientRxImpl elasticsearchClientRx = new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                schemaValidator,
                wvAccessControlsMock,
                restHighLevelClientRx,
                restHighLevelClient);

        String payloadToBeDeleted1 = ResourceUtils.loadResource("/elasticsearch/data/dnpHike1.data.json");
        String payloadToBeDeleted2 = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2.data.json");
        List<String> payload = Arrays.asList(payloadToBeDeleted1, payloadToBeDeleted2);
        Single<BulkResponse> response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, response.blockingGet().status().getStatus());

        //Sleep for 1 sec to ensure that the indexing is done
        Thread.sleep(1000);

        MultiGetResponse getResponse = elasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of("dnpHike123", "dnpHike456")).blockingGet();
        Assert.assertEquals(2, getResponse.getResponses().length);
        Arrays.stream(getResponse.getResponses())
                .filter(resp -> resp.getId().equals("dnpHike123"))
                .forEach(existedDoc -> Assert.assertTrue(existedDoc.getResponse().isExists()));
        Arrays.stream(getResponse.getResponses())
                .filter(resp -> resp.getId().equals("dnpHike456"))
                .forEach(existedDoc -> Assert.assertTrue(existedDoc.getResponse().isExists()));

        QueryObject queryObject = QueryObject.builder(
                "dnpHike", "appName:deleteByApp").build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        BulkByScrollResponse deleteResponse = elasticsearchClientRx.deleteByDataspace(ESIndexTypeEnum.MUTABLE).blockingGet();
        Assert.assertEquals(2, deleteResponse.getDeleted());
    }


    private BulkResponse deleteDocument(List<String> docIds) {
        return elasticsearchClientRx.delete(ESIndexTypeEnum.MUTABLE, docIds).blockingGet();
    }

    private void testUpdateDocument(DocWriteRequest.OpType opType) throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Step #1: Index document
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> indexResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, indexPayload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        Thread.sleep(3000);

        // Step #2: Check document before update
        Request beforeUpdateGetRequest = new Request("GET",
                BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE) + "/_doc/dnpUser123");
        Response beforeUpdateGetResponse = restHighLevelClient
                .getLowLevelClient()
                .performRequest(beforeUpdateGetRequest);
        JsonObject beforeUpdateDnpUser = JsonObject.fromJson(
                EntityUtils.toString(beforeUpdateGetResponse.getEntity())).get();
        assertEquals("Boston",
                beforeUpdateDnpUser
                        .getJsonObject("_source")
                        .getJsonObject("dnpUser")
                        .getJsonObject("address")
                        .getString("city"));

        // Step #3: Update document
        String dnpUserUpdateData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.update.data.json");
        List<String> updatePayload = List.of(dnpUserUpdateData);

        Single<BulkResponse> updateResponse;
        if (opType == DocWriteRequest.OpType.INDEX) {
            updateResponse = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, updatePayload);
        } else {
            updateResponse = elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, updatePayload);
        }
        assertEquals(200, updateResponse.blockingGet().status().getStatus());
        assertEquals(RestStatus.OK, updateResponse.blockingGet().getItems()[0].status());

        // Step #2: Check document after update
        Request afterUpdateGetRequest = new Request("GET",
                BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE) + "/_doc/dnpUser123");
        Response afterUpdateGetResponse = restHighLevelClient
                .getLowLevelClient()
                .performRequest(afterUpdateGetRequest);
        JsonObject afterUpdateDnpUser = JsonObject.fromJson(
                EntityUtils.toString(afterUpdateGetResponse.getEntity())).get();
        assertEquals("Cambridge",
                afterUpdateDnpUser
                        .getJsonObject("_source")
                        .getJsonObject("dnpUser")
                        .getJsonObject("address")
                        .getString("city"));

    }

    private void printPrettyJson(String inputJson) {
        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        JsonParser jp = new JsonParser();
        JsonElement je = jp.parse(inputJson);
        String prettyJsonString = gson.toJson(je);

        System.out.println(prettyJsonString);
    }
}