package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.context.worldview.tldb.ESTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImplTest;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import org.apache.commons.io.IOUtils;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.elasticsearch.ElasticsearchClient;
import software.amazon.awssdk.services.elasticsearch.model.CreateElasticsearchDomainResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;

public class ElasticSearchClientImplTest {

    private static RestHighLevelClient restHighLevelClient = null;
    private static ElasticSearchClientImpl elasticsearchClient = null;

    public static ContextLogger contextLogger;
    public static ModuleContext moduleContext;

    static String appName = "ESClientAppRx-Tester";
    static String dataspace = "default";

    private static final String ELASTICSEARCH_USERNAME = "elastic";
    private static final String ELASTICSEARCH_PASSWORD = "changeme";

    @BeforeClass
    public static void startContainers() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticSearchClientImplTest.class.getSimpleName());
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

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);

        SchemaValidator schemaValidator = ElasticSearchClientRxImplTest.loadSchemaValidator();

        elasticsearchClient = new ElasticSearchClientImpl(eventHeadersMock, schemaValidator, restHighLevelClient);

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
        Try<BulkResponse> response = elasticsearchClient.index(ESTypeEnum.MUTABLE, payload, contextLogger);
        assertEquals(200, response.get().status().getStatus());
        //Sleep for 1 sec to ensure that the indexing is done
        Thread.sleep(1000);
    }

    @Test
    public void testSearch() throws IOException {
        QueryObject queryObject = QueryObject.builder(
                "user-schema.json",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        Try<Response> searchResponse = elasticsearchClient.search(
                ESTypeEnum.MUTABLE,
                queryObject,
                contextLogger
                );
        String searchResult = IOUtils.toString(searchResponse.get().getEntity().getContent(), StandardCharsets.UTF_8);

        System.out.println("****** Search employee ******");
        System.out.println(JsonObject.fromJson(searchResult).get());
        assertEquals(2, JsonObject.fromJson(searchResult).get().getJsonObject("hits")
                .getJsonObject("total")
                .getInteger("value")
                .intValue());
    }

    @Ignore
    @Test
    public void testGet() throws IOException {
        Try<Response> getResponse = elasticsearchClient.get(ESTypeEnum.MUTABLE, Arrays.asList("1", "2"), contextLogger);
        String getResult = IOUtils.toString(getResponse.get().getEntity().getContent(), StandardCharsets.UTF_8);

        System.out.println("****** Get employee ******");
        System.out.println(JsonObject.fromJson(getResult).get());
        assertEquals(2, JsonObject.fromJson(getResult).get().getJsonObject("hits").getInteger("total").intValue());
    }

    @Ignore
    @Test
    public void testDelete() throws IOException {
        Try<Response> deleteResponse = elasticsearchClient.delete(ESTypeEnum.MUTABLE, Arrays.asList("4"), contextLogger);
        String deleteResult = IOUtils.toString(deleteResponse.get().getEntity().getContent(), StandardCharsets.UTF_8);

        System.out.println("****** Delete employee ******");
        System.out.println(JsonObject.fromJson(deleteResult).get());
        System.out.println(deleteResponse.get().getStatusLine().getStatusCode());
        assertEquals(0, JsonObject.fromJson(deleteResult).get().getInteger("deleted").intValue());
    }

    @Test
    public void testBulk() throws IOException {

        JsonObject operationPayload1 = JsonObject.of(
                Map.of("_id", "4"
                ));
        JsonObject operation1 = JsonObject.of(Map.of("delete", operationPayload1));
        JsonObject operationPayload2 = JsonObject.of(
                Map.of("_id", "5"
                ));
        JsonObject operation2 = JsonObject.of(Map.of("delete", operationPayload2));

        String requestBody = operation1.toString() + "\n" + operation2.toString() + "\n\n";

        Request request = new Request(
                "POST",
                String.format("/%s/_doc/_bulk", "mutable"));
        request.setJsonEntity(requestBody);
        Response response = restHighLevelClient.getLowLevelClient().performRequest(request);
        System.out.println(IOUtils.toString(response.getEntity().getContent(), StandardCharsets.UTF_8));


    }
}
