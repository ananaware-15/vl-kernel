package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.context.worldview.tldb.ESTypeEnum;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.io.IOUtils;
import org.apache.http.HttpHost;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;
import org.testcontainers.containers.localstack.LocalStackContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.elasticsearch.ElasticsearchClient;
import software.amazon.awssdk.services.elasticsearch.model.CreateElasticsearchDomainResponse;
import software.amazon.awssdk.services.firehose.FirehoseClient;
import software.amazon.awssdk.services.firehose.model.CreateDeliveryStreamResponse;
import software.amazon.awssdk.services.iam.IamClient;
import software.amazon.awssdk.services.iam.model.CreateRoleResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.*;


public class ESClientImplTest {

    /**
     * Elasticsearch default username, when secured with a license > basic
     */
    private static final String ELASTICSEARCH_USERNAME = "elastic";

    /**
     * Elasticsearch 5.x default password. In 6.x images, there's no security by default as shipped with a basic license.
     */
    private static final String ELASTICSEARCH_PASSWORD = "changeme";

    private static RestClient restClient = null;

    private static FirehoseClient firehoseClient = null;

    private static ElasticsearchClient esClient = null;

    private static IamClient iamClient = null;

    private static ElasticSearchClientImpl elasticsearchClient = null;

    @ClassRule
    public static LocalStackContainer localstack = new LocalStackContainer()
            .withServices(FIREHOSE, IAM, ELASTICSEARCH_SERVICE, ELASTICSEARCH);

    @BeforeClass
    public static void startContainers() throws InterruptedException {
        firehoseClient = FirehoseClient.builder()
                .endpointOverride(localstack.getEndpointOverride(FIREHOSE))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        localstack.getAccessKey(), localstack.getSecretKey()
                )))
                .region(Region.of(localstack.getRegion()))
                .build();

        iamClient = IamClient.builder()
                .endpointOverride(localstack.getEndpointOverride(IAM))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        localstack.getAccessKey(), localstack.getSecretKey()
                )))
                .region(Region.of(localstack.getRegion()))
                .build();

        esClient = ElasticsearchClient.builder()
                .endpointOverride(localstack.getEndpointOverride(ELASTICSEARCH_SERVICE))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        localstack.getAccessKey(), localstack.getSecretKey()
                )))
                .region(Region.of(localstack.getRegion()))
                .build();

        CreateElasticsearchDomainResponse esCreateDomainResponse =
                esClient.createElasticsearchDomain(build -> build.domainName("es1").build());

        restClient = RestClient.builder(HttpHost.create(localstack.getEndpointOverride(ELASTICSEARCH).toString()))
                .build();

        CreateRoleResponse createRoleResponse = iamClient.createRole(builder -> builder
                .roleName("super-role")
                .assumeRolePolicyDocument("{\n" +
                        "  \"Version\": \"2012-10-17\",\n" +
                        "  \"Statement\": [\n" +
                        "    {\n" +
                        "      \"Sid\": \"Stmt1572416334166\",\n" +
                        "      \"Action\": \"*\",\n" +
                        "      \"Effect\": \"Allow\",\n" +
                        "      \"Resource\": \"*\"\n" +
                        "    }\n" +
                        "  ]\n" +
                        "}")
                .build());

        CreateDeliveryStreamResponse createDeliveryStreamResponse = firehoseClient.createDeliveryStream(builder -> builder
                .elasticsearchDestinationConfiguration(esDestBuilder -> esDestBuilder
                        .roleARN(createRoleResponse.role().arn())
                        .clusterEndpoint(localstack.getEndpointOverride(ELASTICSEARCH).toString())
                        .indexName("mutable")
                        .typeName("employee")
                        .build())
                .deliveryStreamType("DirectPut")
                .deliveryStreamName("mutable").build());
        assertEquals(createDeliveryStreamResponse.sdkHttpResponse().statusCode(), 200);

        elasticsearchClient = new ElasticSearchClientImpl(restClient, firehoseClient, null);

        String payload1 = "{" +
                "\"appName\": \"myESApp\"," +
                "\"dataspace\": \"default\"," +
                "\"ownerId\": \"123456\"," +
                "\"id\": \"4e21bceb-7944-4570-95c1-4f5fa931b197\"," +
                "\"schemaId\": \"player-manager:player:v1.json\"," +
                "\"schemaVersion\": 1," +
                "\"dataVersion\": 1," +
                "\"objectType\": \"player-manager:player:v1\"," +
                "\"lastUpdatedDateTime\": 1588702416919," +
                "\"data\":" +
                "{\"first_name\" : \"Carlos\"," +
                "\"last_name\" : \"Moya\"," +
                "\"age\" : 25," +
                "\"about\" : \"I love to go rock climbing\"," +
                "\"interests\": [ \"sports\", \"music\" ]}}";

        String payload2 = "{" +
                "\"appName\": \"myESApp\"," +
                "\"dataspace\": \"default\"," +
                "\"ownerId\": \"123456\"," +
                "\"id\": \"4e21bceb-7944-4570-95c1-4f5fa931b198\"," +
                "\"schemaId\": \"player-manager:player:v1.json\"," +
                "\"schemaVersion\": 1," +
                "\"dataVersion\": 1," +
                "\"objectType\": \"player-manager:player:v1\"," +
                "\"lastUpdatedDateTime\": 1588702416919," +
                "\"data\" :{" +
                "\"first_name\" : \"Andy\"," +
                "\"last_name\" : \"Roddick\"," +
                "\"age\" : 35," +
                "\"about\" : \"I love to go surfing\"," +
                "\"interests\": [ \"sports\", \"music\" ]}}";

        String payload3 = "{" +
                "\"id\": \"4e21bceb-7944-4570-95c1-4f5fa931b199\"," +
                "\"appName\": \"myESApp\"," +
                "\"dataspace\": \"default\"," +
                "\"ownerId\": \"123456\"," +
                "\"schemaId\": \"player-manager:player:v1.json\"," +
                "\"schemaVersion\": 1," +
                "\"dataVersion\": 1," +
                "\"objectType\": \"player-manager:player:v1\"," +
                "\"lastUpdatedDateTime\": 1588702416919," +
                "\"data\": {" +
                "\"first_name\" : \"Lleyton\"," +
                "\"last_name\" : \"Hewitt\"," +
                "\"age\" : 45," +
                "\"about\" : \"I love to go fishing\"," +
                "\"interests\": [ \"sports\", \"videogame\" ]}}";

        List<String> payload = Arrays.asList(payload1, payload2, payload3);
        Try<Response> response = elasticsearchClient.index(ESTypeEnum.MUTABLE, payload);
        assertEquals(200, response.get().getStatusLine().getStatusCode());
        //Sleep for 1 sec to ensure that the indexing is done
        Thread.sleep(1000);
    }

    @Test
    public void testSearch() throws IOException {
        QueryObject queryObject = QueryObject.builder(
                "player-manager:player:v1.json",
                "Hewitt OR surfing")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        Try<Response> searchResponse = elasticsearchClient.search(
                ESTypeEnum.MUTABLE,
                queryObject
                );
        String searchResult = IOUtils.toString(searchResponse.get().getEntity().getContent(), StandardCharsets.UTF_8);

        System.out.println("****** Search employee ******");
        System.out.println(JsonObject.fromJson(searchResult).get());
        assertEquals(2, JsonObject.fromJson(searchResult).get().getJsonObject("hits").getInteger("total").intValue());
    }
    @Ignore
    @Test
    public void testGet() throws IOException {
        Try<Response> getResponse = elasticsearchClient.get(ESTypeEnum.MUTABLE, Arrays.asList("1", "2"));
        String getResult = IOUtils.toString(getResponse.get().getEntity().getContent(), StandardCharsets.UTF_8);

        System.out.println("****** Get employee ******");
        System.out.println(JsonObject.fromJson(getResult).get());
        assertEquals(2, JsonObject.fromJson(getResult).get().getJsonObject("hits").getInteger("total").intValue());
    }
    @Ignore
    @Test
    public void testDelete() throws IOException {
        Try<Response> deleteResponse = elasticsearchClient.delete(ESTypeEnum.MUTABLE, Arrays.asList("4"));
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
        Response response = restClient.performRequest(request);
        System.out.println(IOUtils.toString(response.getEntity().getContent(), StandardCharsets.UTF_8));


    }
}
