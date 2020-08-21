package com.tracelink.dnp.sdk.context.worldview.rx;


import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.ESIndexEnumType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchValidationException;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticSearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticSearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.models.elasticsearch.ElasticsearchConfiguration;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Single;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.junit.*;
import org.junit.rules.TestName;
import org.mockito.Mockito;
import org.testcontainers.containers.localstack.LocalStackContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.time.LocalDateTime;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Tests for the S3ClientRxImpl class
 */
public class ElasticSearchClientRxImplTest  {
    public static String ES_ENDPOINT_URL = "search-jra-6exnyp7qqlhrm7gthkfjfhovjy.us-east-1.es.amazonaws.com";
    @ClassRule
    public static LocalStackContainer localstack = new LocalStackContainer()
            .withServices(LocalStackContainer.Service.S3);

    static ElasticSearchClientRxImpl clientUnderTest;
    static String appName = "ESClientAppRx-Tester";
    static String dataspace = "default";

    //these are used by each s3 client
    public static AwsClientConfiguration awsClientConfiguration;
    public static ModuleContext moduleContext;
    public static ContextLogger contextLogger;

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticSearchClientRxImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        AwsCredentialsProvider awsCredsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create(
                localstack.getAccessKey(), localstack.getSecretKey()
        ));
        java.net.URI awsEndpointOverride = localstack.getEndpointOverride(LocalStackContainer.Service.S3);
        String awsRegion = localstack.getRegion();

        //create the module context
        moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticSearchClientRxImpl.class, moduleContext);

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);

        ElasticsearchConfiguration elasticsearchConfigurationMock = Mockito.mock(ElasticsearchConfiguration.class);
        Mockito.when(elasticsearchConfigurationMock.getVpcEndpoint()).thenReturn(ES_ENDPOINT_URL);

        AwsClientConfiguration awsClientConfigurationMock = Mockito.mock(AwsClientConfiguration.class);
        Mockito.when(awsClientConfigurationMock.getCredentialsProvider()).thenReturn(DefaultCredentialsProvider.builder().build());
        Mockito.when(awsClientConfigurationMock.getElasticsearchConfiguration()).thenReturn(elasticsearchConfigurationMock);
        Mockito.when(awsClientConfigurationMock.getRegion()).thenReturn(Region.US_EAST_1);

        SchemaValidator schemaValidator = loadSchemaValidator();
        clientUnderTest = (ElasticSearchClientRxImpl) (new ElasticSearchClientRxFactory()).createClient(eventHeadersMock,
                awsClientConfigurationMock, schemaValidator, contextLogger);
    }

    @Rule
    public TestName testName = new TestName();

    public static List<JsonNode> readCSV(int max, InputStream csvStream) throws Exception {
        int limit = (max<1?999999:max);
        Pattern pattern = Pattern.compile("\",\"");
        List<JsonNode> docs = new ArrayList<>();

       // "9073508","Fair Haven","Fair Haven,Vermont,United States","21179","US","City",Active
      //  try (BufferedReader in = new BufferedReader(new FileReader(filePathAndName));)
        try (BufferedReader in = new BufferedReader(new InputStreamReader(csvStream)))
        {
            in.lines().skip(1).limit(limit).map(pattern::split).forEach(a -> {
                Map<String,Object> doc = new HashMap<>();

                doc.put("schemaId","city-schema.json");
                doc.put("schemaVersion","1");
                Map<String, Object> data = new HashMap<>();
                data.put("id",a[0].replace("\"",""));
                data.put("city",a[1].replace("\"",""));
                String[] fn = a[2].replace("\"","").split(",");
                String state = fn[fn.length-2<0?0:fn.length-2];
                data.put("state",state);
                data.put("zip",a[3].replace("\"",""));
                doc.put("data",data);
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
            Map<Boolean, List<ElasticSearchValidationResult>> results = clientUnderTest.validateDocs(docs)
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
            Map<Boolean, List<ElasticSearchValidationResult>> results = clientUnderTest.validateDocs(docs)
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

        Map<Boolean, List<ElasticSearchValidationResult>> results = clientUnderTest.validateDocs(docs)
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

        Map<Boolean, List<ElasticSearchValidationResult>> results = clientUnderTest.validateDocs(docs)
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

        Map<Boolean, List<ElasticSearchValidationResult>> results = clientUnderTest.validateDocs(docs)
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    //disabling since it requires a local CSV file containing a list of US cities.
    @Test
    public void testIndexCityData() throws Exception {
        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("data/tldb/ma_cities.csv");
        List<JsonNode> docx = readCSV(num_to_index,in);
        List<String> docs = docx.stream().map(i -> i.toString()).collect(Collectors.toList());


        Single<BulkResponse> single = clientUnderTest.index(ESIndexEnumType.MUTABLE, docs, contextLogger);
        final BulkResponse[] bulkResponse = {null};
        final Throwable[] errs = {null};
        single.subscribe(br -> { bulkResponse[0] = br;
                                 Arrays.stream(br.getItems()).forEach(r -> System.out.println(r));
                                },
                        e -> {contextLogger.error("call to index failed", e); errs[0]=e;});
     //   System.out.println(Thread.currentThread().getName() + " " + LocalDateTime.now());
        if (errs[0] != null) {
            errs[0].printStackTrace();
        }
      //  System.out.println(Thread.currentThread().getName() + " " + LocalDateTime.now());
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
        List<JsonNode> docx = readCSV(num_to_index,in);
        List<String> docs = docx.stream().map(i -> i.toString()).collect(Collectors.toList());

        //misformat item by replacing ," with ,'
        String BAD_JSON = ",'";
        docs.set(4,docs.get(4).replace(",\"", BAD_JSON));

        Single<BulkResponse> single = clientUnderTest.index(ESIndexEnumType.MUTABLE, docs, contextLogger);
        final BulkResponse[] bulkResponse = {null};
        final Throwable[] errs = {null};
        single.subscribe(br -> { bulkResponse[0] = br;
                    Arrays.stream(br.getItems()).forEach(r -> System.out.println(r));
                },
                e -> {contextLogger.error("call to index failed", e); errs[0]=e;});

        if (errs[0] != null) {
            errs[0].printStackTrace();
        }

        Assert.assertNotNull("Exception expected, but not received", errs[0]);
        Assert.assertNotNull(errs[0] instanceof ElasticSearchValidationException);
        ElasticSearchValidationException exc = (ElasticSearchValidationException) errs[0];
        Assert.assertNotNull(exc.getFailedItems());
        Assert.assertTrue(exc.getFailedItems().get(0).getInputToValidate().contains(BAD_JSON));
        Assert.assertTrue(exc.getFailedItems().get(0).getResult().getCause().getMessage()
                .startsWith("Failed to decode: {\"schemaVersion\":\"1\",'data\":"));
    }
}