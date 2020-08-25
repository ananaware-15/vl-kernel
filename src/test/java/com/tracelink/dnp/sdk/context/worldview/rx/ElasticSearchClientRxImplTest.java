package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.context.worldview.tldb.ESTypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchValidationException;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticSearchValidationResult;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Single;
import org.apache.commons.io.IOUtils;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.junit.*;
import org.junit.rules.TestName;
import org.mockito.Mockito;
import org.testcontainers.elasticsearch.ElasticsearchContainer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;

/**
 * Tests for the S3ClientRxImpl class
 */
public class ElasticSearchClientRxImplTest {

    private static RestHighLevelClient restHighLevelClient = null;
    private static ElasticSearchClientRxImpl elasticsearchClientRx;

    private static String appName = "ESClientAppRx-Tester";
    private static String dataspace = "default";

    private static final String ELASTICSEARCH_USERNAME = "elastic";
    private static final String ELASTICSEARCH_PASSWORD = "changeme";

    //these are used by each s3 client
    public static ModuleContext moduleContext;
    public static ContextLogger contextLogger;

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticSearchClientRxImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        ElasticsearchContainer container = new ElasticsearchContainer(
                "docker.elastic.co/elasticsearch/elasticsearch:7.4.0");
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        //create the module context
        moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticSearchClientRxImpl.class, moduleContext);

        contextLogger.info(String.format(
                "Invoked uploadPart on S3Client, s3TypeEnum:%s, keyRelative:%s, partNumber:%d, uploadId:%s",
                S3TypeEnum.DYNAMIC, "myKeyRel", 1, "myUploadId"));
        contextLogger.info(
                "Invoked uploadPart on S3Client, s3TypeEnum:{}, keyRelative:{}, partNumber:{}, uploadId:{}",
                S3TypeEnum.DYNAMIC, "myKeyRel", 1, "myUploadId");

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);

        SchemaValidator schemaValidator = loadSchemaValidator();

        elasticsearchClientRx = new ElasticSearchClientRxImpl(eventHeadersMock, schemaValidator, restHighLevelClient);

        String payload1 = "{" +
                "\"id\": \"00001\"," +
                "\"schemaId\": \"user-schema.json\"," +
                "\"schemaVersion\": 1," +
                "\"dataVersion\": 1," +
                "\"lastUpdatedDateTime\": 1588702416919," +
                "\"data\":" +
                "{\"firstName\": \"Carlos\"," +
                "    \"lastName\": \"Moya\"," +
                "    \"phone\": \"1234567890\"," +
                "    \"address\": {" +
                "      \"addressLine1\": \"100 new street\"," +
                "      \"addressLine2\": \"\"," +
                "      \"city\": \"Boston\"," +
                "      \"state\": \"MA\"," +
                "      \"country\": \"US\"," +
                "      \"zip\": 12345" +
                "    }}}";


        String payload2 = "{" +
                "\"id\": \"00002\"," +
                "\"schemaId\": \"user-schema.json\"," +
                "\"schemaVersion\": 1," +
                "\"dataVersion\": 1," +
                "\"lastUpdatedDateTime\": 1588702416919," +
                "\"data\":" +
                "{\"firstName\": \"Andy\"," +
                "    \"lastName\": \"Roddick\"," +
                "    \"phone\": \"1234567890\"," +
                "    \"address\": {" +
                "      \"addressLine1\": \"100 new street\"," +
                "      \"addressLine2\": \"\"," +
                "      \"city\": \"Somerville\"," +
                "      \"state\": \"MA\"," +
                "      \"country\": \"US\"," +
                "      \"zip\": 12345" +
                "    }}}";

        String payload3 = "{" +
                "\"id\": \"00003\"," +
                "\"schemaId\": \"user-schema.json\"," +
                "\"schemaVersion\": 1," +
                "\"dataVersion\": 1," +
                "\"lastUpdatedDateTime\": 1588702416919," +
                "\"data\":" +
                "{\"firstName\": \"Llyton\"," +
                "    \"lastName\": \"Hewitt\"," +
                "    \"phone\": \"1234567890\"," +
                "    \"address\": {" +
                "      \"addressLine1\": \"100 new street\"," +
                "      \"addressLine2\": \"\"," +
                "      \"city\": \"Cambridge\"," +
                "      \"state\": \"MA\"," +
                "      \"country\": \"US\"," +
                "      \"zip\": 12345" +
                "    }}}";

        List<String> payload = Arrays.asList(payload1, payload2, payload3);
        Single<BulkResponse> response = elasticsearchClientRx.index(ESTypeEnum.MUTABLE, payload, contextLogger);
        assertEquals(200, response.blockingGet().status().getStatus());
        //Sleep for 1 sec to ensure that the indexing is done
        Thread.sleep(1000);
    }

    @Rule
    public TestName testName = new TestName();

    public static List<JsonNode> readCSV(int max, InputStream csvStream) throws Exception {
        int limit = (max < 1 ? 999999 : max);
        Pattern pattern = Pattern.compile("\",\"");
        List<JsonNode> docs = new ArrayList<>();

       // "9073508","Fair Haven","Fair Haven,Vermont,United States","21179","US","City",Active
      //  try (BufferedReader in = new BufferedReader(new FileReader(filePathAndName));)
        try (BufferedReader in = new BufferedReader(new InputStreamReader(csvStream)))
        {
            in.lines().skip(1).limit(limit).map(pattern::split).forEach(a -> {
                Map<String,Object> doc = new HashMap<>();

                doc.put("schemaId", "city-schema.json");
                doc.put("schemaVersion", "1");
                Map<String, Object> data = new HashMap<>();
                data.put("id", a[0].replace("\"", ""));
                data.put("city", a[1].replace("\"", ""));
                String[] fn = a[2].replace("\"", "").split(",");
                String state = fn[fn.length - 2 < 0 ? 0 : fn.length - 2];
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
        schemas.add(userSchemaStr);
        schemas.add(citySchemaStr);

        schemaValidator.loadSchemas(schemas);
        return schemaValidator;
    }

    /**
     * returns the name of the currently executing test method
     *
     * @return
     */
    public String getTestName() {
        return testName.getMethodName();
    }

    @Test
    public void testValidateWithValidDocuments() throws Exception {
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
    public void testValidateWithValidCity() throws Exception {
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
    public void testIndexWithValidCity() throws Exception {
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
    public void testValidateWithBothGoodAndBad() throws Exception {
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
    public void testValidateWithInvalidDocuments() throws Exception {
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
        List<String> docs = docx.stream().map(i -> i.toString()).collect(Collectors.toList());


        Single<BulkResponse> single = elasticsearchClientRx.index(ESTypeEnum.MUTABLE, docs, contextLogger);
        final BulkResponse[] bulkResponse = {null};
        final Throwable[] errs = {null};
        single.subscribe(br -> { bulkResponse[0] = br;
                                 Arrays.stream(br.getItems()).forEach(r -> System.out.println(r));
                                },
                        e -> {contextLogger.error("call to index failed", e); errs[0]=e;});

        Assert.assertNull("Exception was thrown", errs[0]);
        Assert.assertNotNull(bulkResponse[0]);
        Assert.assertFalse(bulkResponse[0].hasFailures());
        Assert.assertEquals(bulkResponse[0].getItems().length,num_to_index);
       // System.out.println(Thread.currentThread().getName() + " " + LocalDateTime.now());
        for (BulkItemResponse bulkItemResponse : bulkResponse[0]) {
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
        List<String> docs = docx.stream().map(i -> i.toString()).collect(Collectors.toList());

        //misformat item by replacing ," with ,'
        String BAD_JSON = ",'";
        docs.set(4, docs.get(4).replace(",\"", BAD_JSON));

        Single<BulkResponse> single = elasticsearchClientRx.index(ESTypeEnum.MUTABLE, docs, contextLogger);
        final BulkResponse[] bulkResponse = {null};
        final Throwable[] errs = {null};
        single.subscribe(br -> {
                    bulkResponse[0] = br;
                    Arrays.stream(br.getItems()).forEach(r -> System.out.println(r));
                },
                e -> {
                    contextLogger.error("call to index failed", e);
                    errs[0] = e;
                });

        Assert.assertNotNull("Exception expected, but not received", errs[0]);
        Assert.assertNotNull(errs[0] instanceof ElasticSearchValidationException);
        ElasticSearchValidationException exc = (ElasticSearchValidationException) errs[0];
        Assert.assertNotNull(exc.getFailedItems());
        Assert.assertTrue(exc.getFailedItems().get(0).getInputToValidate().contains(BAD_JSON));
        Assert.assertTrue(exc.getFailedItems().get(0).getResult().getCause().getMessage()
                .startsWith("Failed to decode: {\"schemaVersion\":\"1\",'data\":"));
    }

    public void testSearch() throws IOException {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        Single<Response> searchResponse = elasticsearchClientRx.search(
                ESTypeEnum.MUTABLE,
                queryObject,
                contextLogger
        );
        String searchResult = IOUtils.toString(searchResponse.blockingGet().getEntity().getContent(), StandardCharsets.UTF_8);

        System.out.println("****** Search employee ******");
        System.out.println(JsonObject.fromJson(searchResult).get());
        assertEquals(2, JsonObject.fromJson(searchResult).get().getJsonObject("hits")
                .getJsonObject("total")
                .getInteger("value")
                .intValue());
        assertEquals("Hewitt", JsonObject.fromJson(searchResult).get()
                .getJsonObject("hits")
                .getJsonArray("hits")
                .getJsonObject(1)
                .getJsonObject("_source")
                .getJsonObject("data")
                .getString("lastName"));
    }

    @Test
    public void testSearchWithNonExistingSchema() throws IOException {
        QueryObject queryObject = QueryObject.builder(
                "random-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        Single<Response> searchResponse = elasticsearchClientRx.search(
                ESTypeEnum.MUTABLE,
                queryObject,
                contextLogger
        );
        String searchResult = IOUtils.toString(searchResponse.blockingGet().getEntity().getContent(), StandardCharsets.UTF_8);

        System.out.println("****** Search employee ******");
        System.out.println(JsonObject.fromJson(searchResult).get());
        assertEquals(0, JsonObject.fromJson(searchResult).get().getJsonObject("hits")
                .getJsonObject("total")
                .getInteger("value")
                .intValue());
    }

    @Test
    public void testSearchWithNoMatchingQueryString() throws IOException {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "random query string")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        Single<Response> searchResponse = elasticsearchClientRx.search(
                ESTypeEnum.MUTABLE,
                queryObject,
                contextLogger
        );
        String searchResult = IOUtils.toString(searchResponse.blockingGet().getEntity().getContent(), StandardCharsets.UTF_8);

        System.out.println("****** Search employee ******");
        System.out.println(JsonObject.fromJson(searchResult).get());
        assertEquals(0, JsonObject.fromJson(searchResult).get().getJsonObject("hits")
                .getJsonObject("total")
                .getInteger("value")
                .intValue());
    }

    @Test(expected = ClassCastException.class)
    public void testSearchWithIncorrectQueryStringParam() throws IOException {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, "incorrect_type")
                .build();
        Single<Response> searchResponse = elasticsearchClientRx.search(
                ESTypeEnum.MUTABLE,
                queryObject,
                contextLogger
        );
        String searchResult = IOUtils.toString(searchResponse.blockingGet().getEntity().getContent(), StandardCharsets.UTF_8);
    }
}