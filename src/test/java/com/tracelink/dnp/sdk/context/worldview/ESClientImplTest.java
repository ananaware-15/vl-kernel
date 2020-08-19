package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.worldview.tldb.ESIndexEnumType;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.io.IOUtils;
import org.apache.http.HttpHost;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.testcontainers.containers.localstack.LocalStackContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.elasticsearch.ElasticsearchClient;
import software.amazon.awssdk.services.elasticsearch.model.CreateElasticsearchDomainResponse;
import software.amazon.awssdk.services.firehose.FirehoseClient;
import software.amazon.awssdk.services.firehose.model.CreateDeliveryStreamResponse;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchResponse;
import software.amazon.awssdk.services.iam.IamClient;
import software.amazon.awssdk.services.iam.model.CreateRoleResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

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

    private static RestHighLevelClient restHighLevelClient = null;

    private static FirehoseClient firehoseClient = null;

    private static ElasticsearchClient esClient = null;

    private static IamClient iamClient = null;

    private static ElasticSearchClientImpl elasticsearchClient = null;

//    @ClassRule
//    public static LocalStackContainer localstack = new LocalStackContainer()
//            .withServices(FIREHOSE, IAM, ELASTICSEARCH_SERVICE, ELASTICSEARCH);
//
//    @BeforeClass
//    public static void startContainers() throws InterruptedException {
//        firehoseClient = FirehoseClient.builder()
//                .endpointOverride(localstack.getEndpointOverride(FIREHOSE))
//                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
//                        localstack.getAccessKey(), localstack.getSecretKey()
//                )))
//                .region(Region.of(localstack.getRegion()))
//                .build();
//
//        iamClient = IamClient.builder()
//                .endpointOverride(localstack.getEndpointOverride(IAM))
//                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
//                        localstack.getAccessKey(), localstack.getSecretKey()
//                )))
//                .region(Region.of(localstack.getRegion()))
//                .build();
//
//        esClient = ElasticsearchClient.builder()
//                .endpointOverride(localstack.getEndpointOverride(ELASTICSEARCH_SERVICE))
//                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
//                        localstack.getAccessKey(), localstack.getSecretKey()
//                )))
//                .region(Region.of(localstack.getRegion()))
//                .build();
//
//        CreateElasticsearchDomainResponse esCreateDomainResponse =
//                esClient.createElasticsearchDomain(build -> build.domainName("es1").build());
//
//        restClient = RestClient.builder(HttpHost.create(localstack.getEndpointOverride(ELASTICSEARCH).toString()))
//                .build();
//
//        CreateRoleResponse createRoleResponse = iamClient.createRole(builder -> builder
//                .roleName("super-role")
//                .assumeRolePolicyDocument("{\n" +
//                        "  \"Version\": \"2012-10-17\",\n" +
//                        "  \"Statement\": [\n" +
//                        "    {\n" +
//                        "      \"Sid\": \"Stmt1572416334166\",\n" +
//                        "      \"Action\": \"*\",\n" +
//                        "      \"Effect\": \"Allow\",\n" +
//                        "      \"Resource\": \"*\"\n" +
//                        "    }\n" +
//                        "  ]\n" +
//                        "}")
//                .build());
//
//        CreateDeliveryStreamResponse createDeliveryStreamResponse = firehoseClient.createDeliveryStream(builder -> builder
//                .elasticsearchDestinationConfiguration(esDestBuilder -> esDestBuilder
//                        .roleARN(createRoleResponse.role().arn())
//                        .clusterEndpoint(localstack.getEndpointOverride(ELASTICSEARCH).toString())
//                        .indexName("mutable")
//                        .typeName("employee")
//                        .build())
//                .deliveryStreamType("DirectPut")
//                .deliveryStreamName("mutable").build());
//        assertEquals(createDeliveryStreamResponse.sdkHttpResponse().statusCode(), 200);
//
//        elasticsearchClient = new ElasticSearchClientImpl(restClient, firehoseClient);
//
//        String payload1 = "{\"employee\":" +
//                " {\"id\": 1," +
//                "\"first_name\" : \"Carlos\"," +
//                "\"last_name\" : \"Moya\"," +
//                "\"age\" : 25," +
//                "\"about\" : \"I love to go rock climbing\"," +
//                "\"interests\": [ \"sports\", \"music\" ]}}";
//
//        String payload2 = "{\"employee\":" +
//                " {\"id\": 2," +
//                "\"first_name\" : \"Andy\"," +
//                "\"last_name\" : \"Roddick\"," +
//                "\"age\" : 35," +
//                "\"about\" : \"I love to go surfing\"," +
//                "\"interests\": [ \"sports\", \"music\" ]}}";
//
//        String payload3 = "{\"employee\":" +
//                " {\"id\": 3," +
//                "\"first_name\" : \"Lleyton\"," +
//                "\"last_name\" : \"Hewitt\"," +
//                "\"age\" : 45," +
//                "\"about\" : \"I love to go fishing\"," +
//                "\"interests\": [ \"sports\", \"videogame\" ]}}";
//
//        List<String> payload = Arrays.asList(payload1, payload2, payload3);
//        Try<PutRecordBatchResponse> response = elasticsearchClient.index(ESIndexEnumType.MUTABLE, payload);
//        assertEquals(0, response.get().failedPutCount().intValue());
//        //Sleep for 1 sec to ensure that the indexing is done
//        Thread.sleep(1000);
//    }
//
//    @Test
//    public void testSearch() throws IOException {
//        Try<Response> searchResponse = elasticsearchClient.search(ESIndexEnumType.MUTABLE, Arrays.asList("Hewitt", "surfing"));
//        String searchResult = IOUtils.toString(searchResponse.get().getEntity().getContent(), StandardCharsets.UTF_8);
//
//        System.out.println("****** Search employee ******");
//        System.out.println(JsonObject.fromJson(searchResult).get());
//        assertEquals(2, JsonObject.fromJson(searchResult).get().getJsonObject("hits").getInteger("total").intValue());
//    }
//
//    @Test
//    public void testGet() throws IOException {
//        Try<Response> getResponse = elasticsearchClient.get(ESIndexEnumType.MUTABLE, Arrays.asList("1", "2"));
//        String getResult = IOUtils.toString(getResponse.get().getEntity().getContent(), StandardCharsets.UTF_8);
//
//        System.out.println("****** Get employee ******");
//        System.out.println(JsonObject.fromJson(getResult).get());
//        assertEquals(2, JsonObject.fromJson(getResult).get().getJsonObject("hits").getInteger("total").intValue());
//    }
//
//    @Test
//    public void testDelete() throws IOException {
//        Try<Response> deleteResponse = elasticsearchClient.delete(ESIndexEnumType.MUTABLE, Arrays.asList("1"));
//        String deleteResult = IOUtils.toString(deleteResponse.get().getEntity().getContent(), StandardCharsets.UTF_8);
//
//        System.out.println("****** Delete employee ******");
//        System.out.println(JsonObject.fromJson(deleteResult).get());
//        assertEquals(1, JsonObject.fromJson(deleteResult).get().getInteger("deleted").intValue());
//    }
}
