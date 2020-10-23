package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.exceptions.ElasticSearchValidationException;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticSearchValidationResult;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RestClient;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.aggregations.metrics.Avg;
import org.junit.Ignore;
import org.mockito.Mockito;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.AfterClass;
import org.junit.Test;
import org.testcontainers.elasticsearch.ElasticsearchContainer;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.time.LocalDateTime;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.HashMap;

import static org.junit.Assert.assertEquals;

/**
 * Tests for the {@link ElasticSearchClientRxImpl} class
 */
@Ignore
public class ElasticSearchClientRxImplTest {

    public static final String ELASTICSEARCH_DOCKER_IMAGE = "docker.elastic.co/elasticsearch/elasticsearch:7.4.0";
    public static final String ELASTICSEARCH_USERNAME = "elastic";
    public static final String ELASTICSEARCH_PASSWORD = "changeme";

    private static ElasticSearchClientRxImpl elasticsearchClientRx;
    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static final Vertx vertx = Vertx.vertx();

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticSearchClientRxImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        ElasticsearchContainer container = new ElasticsearchContainer(ELASTICSEARCH_DOCKER_IMAGE);
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        RestHighLevelClient restHighLevelClient = RestHighLevelClient.create(vertx, RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        //create the module context
        moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticSearchClientRxImpl.class, moduleContext);

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        String appName = "ESClientAppRx-Tester";
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        String dataspace = "default";
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);

        SchemaValidator schemaValidator = loadSchemaValidator();

        elasticsearchClientRx = new ElasticSearchClientRxImpl(contextLogger,
                                                              DnpHeaderDataAdapter.from(eventHeadersMock),
                schemaValidator,
                restHighLevelClient);

        String payloadToBeDeleted = ResourceUtils.loadResource("/data/user_1.json");
        String payloadToBeSearched1 = ResourceUtils.loadResource("/data/user_2.json");
        String payloadToBeSearched2 = ResourceUtils.loadResource("/data/user_3.json");

        List<String> payload = Arrays.asList(payloadToBeDeleted, payloadToBeSearched1, payloadToBeSearched2);
        Single<BulkResponse> response = elasticsearchClientRx.index(ESTypeEnum.MUTABLE, payload);
        assertEquals(200, response.blockingGet().status().getStatus());

        //Sleep for 1 sec to ensure that the indexing is done
        Thread.sleep(1000);
    }

    @AfterClass
    public static void after() {
        vertx.close();
    }

    public static List<JsonNode> readCSV(int max, InputStream csvStream) throws Exception {
        int limit = (max < 1 ? 999999 : max);
        Pattern pattern = Pattern.compile("\",\"");
        List<JsonNode> docs = new ArrayList<>();

        try (BufferedReader in = new BufferedReader(new InputStreamReader(csvStream))) {
            in.lines().skip(1).limit(limit).map(pattern::split).forEach(a -> {
                Map<String, Object> doc = new HashMap<>();

                doc.put("schemaId", "city-schema.json");
                doc.put("schemaVersion", "1");
                Map<String, Object> data = new HashMap<>();
                data.put("id", a[0].replace("\"", ""));
                data.put("city", a[1].replace("\"", ""));
                String[] fn = a[2].replace("\"", "").split(",");
                String state = fn[Math.max(fn.length - 2, 0)];
                data.put("state", state);
                data.put("zip", a[3].replace("\"", ""));
                doc.put("data", data);
                ObjectMapper mapper = new ObjectMapper();
                JsonNode jsonNode = mapper.valueToTree(doc);
                docs.add(jsonNode);
                System.out.println(doc.get("data"));
            });
            return docs;
        }
    }

    public static SchemaValidator loadSchemaValidator() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator();
        List<String> schemas = new ArrayList<>();

        // load the schemas for these tests
        String userSchemaStr = ResourceUtils.loadResource("/schemas/user-schema.json");
        String citySchemaStr = ResourceUtils.loadResource("/schemas/city-schema.json");
        String dnpUserSchemaStr = ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser.schema.json");
        String dnpHikeSchemaStr = ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike.schema.json");
        schemas.add(userSchemaStr);
        schemas.add(citySchemaStr);
        schemas.add(dnpUserSchemaStr);
        schemas.add(dnpHikeSchemaStr);

        schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(schemas).get());
        return schemaValidator;
    }

    @Test
    public void testValidateWithValidDocuments() {
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/data/user.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticSearchValidationResult>> results = elasticsearchClientRx.validateDocs(docs)
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testValidateWithValidCity() {
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/data/city.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticSearchValidationResult>> results = elasticsearchClientRx.validateDocs(docs)
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testIndexWithValidCity() {
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/data/city.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticSearchValidationResult>> results = elasticsearchClientRx.validateDocs(docs)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals(0, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateWithBothGoodAndBad() {
        // load a user object from a local json file
        String badDataStr = ResourceUtils.loadResource("/data/bad-user.json");
        // JsonNode badData = Json.decodeValue(userDataStr, JsonNode.class).get();

        String goodDataStr = ResourceUtils.loadResource("/data/user.json");
        // JsonNode goodData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(goodDataStr);
        docs.add(badDataStr);

        Map<Boolean, List<ElasticSearchValidationResult>> results = elasticsearchClientRx.validateDocs(docs)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateWithInvalidDocuments() {
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/data/bad-user.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticSearchValidationResult>> results = elasticsearchClientRx.validateDocs(docs)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testIndexCityData() throws Exception {
        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("data/tldb/ma_cities.csv");
        List<JsonNode> docx = readCSV(num_to_index, in);
        List<String> docs = docx.stream().map(JsonNode::toString).collect(Collectors.toList());


        Single<BulkResponse> response = elasticsearchClientRx.index(ESTypeEnum.MUTABLE, docs);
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
        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("data/tldb/ma_cities.csv");
        List<JsonNode> docx = readCSV(num_to_index, in);
        List<String> docs = docx.stream().map(JsonNode::toString).collect(Collectors.toList());

        //misformat item by replacing ," with ,'
        String BAD_JSON = ",'";
        docs.set(4, docs.get(4).replace(",\"", BAD_JSON));

        Single<BulkResponse> response = elasticsearchClientRx.index(ESTypeEnum.MUTABLE, docs);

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
        assert errs[0] instanceof ElasticSearchValidationException;
        ElasticSearchValidationException exc = (ElasticSearchValidationException) errs[0];
        Assert.assertNotNull(exc.getFailedItems());
        Assert.assertTrue(exc.getFailedItems().get(0).getInputToValidate().contains(BAD_JSON));
        Assert.assertTrue(exc.getFailedItems().get(0).getResult().getCause().getMessage()
                .startsWith("Failed to decode: {\"schemaVersion\":\"1\",'data\":"));
    }

    @Test
    public void testSearch() {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testSearchWithPagination() {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(0)
                .withResultSize(1)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getHits().length);

        QueryObject queryObject2 = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(1)
                .withResultSize(1)
                .build();

        SearchResponse searchResponse2 = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject2).blockingGet();
        assertEquals(1, searchResponse2.getHits().getHits().length);

        QueryObject queryObject3 = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(0)
                .withResultSize(3)
                .build();
        SearchResponse searchResponse3 = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject3).blockingGet();
        assertEquals(2, searchResponse3.getHits().getHits().length);
    }

    @Test
    public void testSearchWithAggregation() {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .withAggregationQuery("{\"aggs\": {\"avg_age\":{\"avg\":{\"field\":\"data.age\"}}}}")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        Avg agg = searchResponse.getAggregations().get("avg_age");
        assertEquals(38.5, agg.getValue(), 0);
    }

    @Test(expected = ElasticsearchStatusException.class)
    public void testSearchFailedWhenWildCardDisabled() {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "*Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, false)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject).blockingGet();
    }

    @Test
    public void testSearchWithNonExistingSchema() {
        QueryObject queryObject = QueryObject.builder(
                "random-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testSearchWithNoMatchingQueryString() {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "random query string")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test(expected = ClassCastException.class)
    public void testSearchWithIncorrectQueryStringParam() {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, "incorrect_type")
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    @Test
    public void testDelete() {
        BulkResponse deleteReponse = elasticsearchClientRx
                .delete(ESTypeEnum.MUTABLE, List.of("user-schema.json00001"))
                .blockingGet();

        Assert.assertEquals(RestStatus.OK, deleteReponse.getItems()[0].status());
    }

    @Test
    public void testDeleteNonExistingDocument() {
        BulkResponse deleteReponse = elasticsearchClientRx
                .delete(ESTypeEnum.MUTABLE, List.of("random_id"))
                .blockingGet();

        Assert.assertEquals(RestStatus.NOT_FOUND, deleteReponse.getItems()[0].status());
    }
}