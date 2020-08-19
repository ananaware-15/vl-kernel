package com.tracelink.dnp.sdk.context.worldview.rx;


import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.ESIndexEnumType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.EsSchemaValidationException;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticSearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.models.elasticsearch.ElasticsearchConfiguration;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Single;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.junit.*;
import org.junit.rules.TestName;
import org.mockito.Mockito;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.shaded.com.fasterxml.jackson.core.JsonProcessingException;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.time.LocalDateTime;
import java.util.*;
import java.util.regex.Pattern;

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
        System.out.println(String.format("**** Begin Test %s", ElasticSearchClientRxImplTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        AwsCredentialsProvider awsCredsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create(
                localstack.getAccessKey(), localstack.getSecretKey()
        ));
        java.net.URI awsEndpointOverride = localstack.getEndpointOverride(LocalStackContainer.Service.S3);
        String awsRegion = localstack.getRegion();

        //create the module context
        moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        //create ContextLogger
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

        clientUnderTest = (ElasticSearchClientRxImpl) (new ElasticSearchClientRxFactory()).createClient(eventHeadersMock, awsClientConfigurationMock,contextLogger);
    }

    @Rule
    public TestName testName = new TestName();

    public static List<JsonNode> readCSV(int max, String filePathAndName) throws Exception {
        int limit = (max<1?999999:max);
        Pattern pattern = Pattern.compile("\",\"");
        List<JsonNode> docs = new ArrayList<>();

       // "9073508","Fair Haven","Fair Haven,Vermont,United States","21179","US","City",Active
        try (BufferedReader in = new BufferedReader(new FileReader(filePathAndName));)
        {
            in.lines().skip(1).limit(limit).map(line -> {
                String[] x = pattern.split(line);
                return x;
                }).forEach(a -> {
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

    /**
     * returns the name of the currently executing test method
     * @return
     */
    public String getTestName() {
        return testName.getMethodName();
    }

    @Test
    public void testValidateWithValidDocuments() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator();
        List<String> schemas = new ArrayList<>();

        // load the schema
        String userSchemaStr = ResourceUtils.loadResource("/schemas/user-schema.json");
        schemas.add(userSchemaStr);
        schemaValidator.loadSchemas(schemas);

        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/data/user.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<JsonNode> docs = new ArrayList<>();
        docs.add(userData);

        try {
            clientUnderTest.setSchemaValidator(schemaValidator);
            List<WorldviewValidationResult> failures = clientUnderTest.validateDocs(docs);
            Assert.assertTrue(failures.size() == 0);
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testValidateWithValidCity() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator();
        List<String> schemas = new ArrayList<>();

        // load the schema
        String userSchemaStr = ResourceUtils.loadResource("/schemas/city-schema.json");
        schemas.add(userSchemaStr);
        schemaValidator.loadSchemas(schemas);

        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/data/city.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<JsonNode> docs = new ArrayList<>();
        docs.add(userData);

        try {
            clientUnderTest.setSchemaValidator(schemaValidator);
            List<WorldviewValidationResult> failures = clientUnderTest.validateDocs(docs);
            Assert.assertTrue(failures.size() == 0);
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testIndexWithValidCity() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator();
        List<String> schemas = new ArrayList<>();

        // load the schema
        String userSchemaStr = ResourceUtils.loadResource("/schemas/city-schema.json");
        schemas.add(userSchemaStr);
        schemaValidator.loadSchemas(schemas);

        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/data/city.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<JsonNode> docs = new ArrayList<>();
        docs.add(userData);

        try {
            clientUnderTest.setSchemaValidator(schemaValidator);
            List<WorldviewValidationResult> failures = clientUnderTest.validateDocs(docs);
            Assert.assertTrue(failures.size() == 0);
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testValidateWithInvalidDocuments() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator();
        List<String> schemas = new ArrayList<>();

        // load the schema
        String userSchemaStr = ResourceUtils.loadResource("/schemas/user-schema.json");
        schemas.add(userSchemaStr);
        schemaValidator.loadSchemas(schemas);

        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/data/bad-user.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<JsonNode> docs = new ArrayList<>();
        docs.add(userData);

        clientUnderTest.setSchemaValidator(schemaValidator);
        List<WorldviewValidationResult> failures = clientUnderTest.validateDocs(docs);
        Assert.assertTrue(failures.size() > 0);
        Assert.assertTrue( failures.get(0).getResult().toString().contains("error: object has missing required properties ([\"state\"])"));
    }

    //@Test
    public void testIndexCityData() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator();
        List<String> schemas = new ArrayList<>();

        // load the schema
        String userSchemaStr = ResourceUtils.loadResource("/schemas/city-schema.json");
        schemas.add(userSchemaStr);
        schemaValidator.loadSchemas(schemas);

        int num_to_index = 10;
        List<JsonNode> docs = readCSV(num_to_index,"/Users/jarbo/Downloads/us_cities.csv");

        clientUnderTest.setSchemaValidator(schemaValidator);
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
        Assert.assertNull("Exception was thrown", errs[0]);
        Assert.assertNotNull(bulkResponse[0]);
        Assert.assertFalse(bulkResponse[0].hasFailures());
        Assert.assertEquals(bulkResponse[0].getItems().length,num_to_index);

        for (BulkItemResponse bulkItemResponse : bulkResponse[0]) {
            BulkItemResponse.Failure failure =
                    bulkItemResponse.getFailure();
            System.out.println(bulkItemResponse.getFailureMessage());
            System.out.println(bulkItemResponse.getOpType());
            System.out.println(bulkItemResponse.status());
            System.out.println(bulkItemResponse.getResponse());
        }

    }
}