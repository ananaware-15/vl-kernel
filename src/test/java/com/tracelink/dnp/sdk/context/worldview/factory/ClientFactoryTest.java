package com.tracelink.dnp.sdk.context.worldview.factory;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticSearchClient;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImplTest;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.exceptions.ElasticSearchMappingLoadingException;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.CreateIndexRequest;
import org.elasticsearch.common.xcontent.XContentType;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.BDDMockito;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.elasticsearch.ElasticsearchContainer;

import java.util.List;

import static com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImplTest.*;
import static org.junit.Assert.assertEquals;
import static org.powermock.api.mockito.PowerMockito.spy;

@Ignore
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticSearchClientFactory.class})
public class ClientFactoryTest {

    private static RestHighLevelClient restHighLevelClient;
    private static ElasticSearchClientRxImpl elasticsearchClientRx;
    private static io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient restHighLevelClientRx;
    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static ClientFactory clientFactoryMock;
    private static final Vertx vertx = Vertx.vertx();

    @Mock
    private static EventHeaders eventHeadersMock;


    @BeforeClass
    public static void startContainers() throws Exception {
        ElasticsearchContainer container = new ElasticsearchContainer(ELASTICSEARCH_DOCKER_IMAGE);
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        CreateIndexRequest createMutableIndexRequest =
                new CreateIndexRequest(BaseElasticSearchClient.getIndexByType(ESTypeEnum.MUTABLE));
        CreateIndexRequest createWriteOnceIndexRequest =
                new CreateIndexRequest(BaseElasticSearchClient.getIndexByType(ESTypeEnum.WRITE_ONCE));
        restHighLevelClient.indices().create(createMutableIndexRequest, RequestOptions.DEFAULT);
        restHighLevelClient.indices().create(createWriteOnceIndexRequest, RequestOptions.DEFAULT);

        SchemaValidator schemaValidator = ElasticSearchClientRxImplTest.loadSchemaValidator();

        moduleContext = Mockito.mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(ElasticSearchClientRxImpl.class, moduleContext);

        restHighLevelClientRx = io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient
                .create(vertx, RestClient.builder(
                        HttpHost.create(container.getHttpHostAddress())));

        elasticsearchClientRx = new ElasticSearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeadersMock),
                schemaValidator,
                restHighLevelClientRx);

    }

    /**
     * Build the client factory spy
     */
    @Before
    public void buildClientFactorySpy() {
        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext,contextLogger))
                .willReturn(Mockito.mock(AwsHub.class));
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        clientFactoryMock = spy(new ElasticSearchClientFactory(contextLogger, DnpHeaderDataAdapter.from(eventHeadersMock),
                moduleContext, vertx));
    }

    @Test
    public void testLoadMappingsIntoElasticsearch() throws Exception {

        String dnpUserMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json");
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        Maybe<List<String>> mappings = Maybe.just(List.of(dnpUserMapping, dnpHikeMapping));
        PowerMockito.doReturn(mappings).when(clientFactoryMock, "getElasticsearchMapping");

        Single<List<AcknowledgedResponse>> response = clientFactoryMock.loadElasticsearchMapping(restHighLevelClient);
        assertEquals(true, response.blockingGet().get(0).isAcknowledged());

        Request mappingRequest = new Request("GET",
                BaseElasticSearchClient.getIndexByType(ESTypeEnum.MUTABLE) + "/_mapping");
        Response mappingResponse = restHighLevelClient.getLowLevelClient().performRequest(mappingRequest);

        JsonObject mappingJson = JsonObject.fromJson(EntityUtils.toString(mappingResponse.getEntity())).get();
        assertEquals("text", mappingJson.getJsonObject("mutable")
                .getJsonObject("mappings")
                .getJsonObject("properties")
                .getJsonObject("dnpUser")
                .getJsonObject("properties")
                .getJsonObject("username").getString("type"));
    }

    @Test(expected = ElasticSearchMappingLoadingException.class)
    public void testLoadMappingsFieldWithConflictingType() throws Exception {

        String dnpUserMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json");
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        String schemaIdTypeConflictMapping = ResourceUtils
                .loadResource("/elasticsearch/mappings/schemaIdTypeConflict.mapping.json");
        Maybe<List<String>> mappings = Maybe.just(List.of(dnpUserMapping, dnpHikeMapping, schemaIdTypeConflictMapping));
        PowerMockito.doReturn(mappings).when(clientFactoryMock, "getElasticsearchMapping");

        try {
            List<AcknowledgedResponse> response = clientFactoryMock
                    .loadElasticsearchMapping(restHighLevelClient).blockingGet();
        } catch (ElasticSearchMappingLoadingException exception) {
            assert(exception.getMessage().contains("Cannot initialize elasticsearch mappings"));
            throw exception;
        }
    }

    @Test
    public void testIndexAndSearchDocumentWithStaticMapping() throws Exception {

        // Step #1: Loading mappings
        String dnpUserMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json");
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        Maybe<List<String>> mappings = Maybe.just(List.of(dnpUserMapping, dnpHikeMapping));
        PowerMockito.doReturn(mappings).when(clientFactoryMock, "getElasticsearchMapping");

        Single<List<AcknowledgedResponse>> loadResponse = clientFactoryMock
                .loadElasticsearchMapping(restHighLevelClient);
        assertEquals(true, loadResponse.blockingGet().get(0).isAcknowledged());

        // Step #2: Index documents
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser.data.json");
        String dnpHikeData = ResourceUtils.loadResource("/elasticsearch/data/dnpHike.data.json");

        List<String> payload = List.of(dnpUserData, dnpHikeData);

        Single<BulkResponse> indexResponse = elasticsearchClientRx.index(ESTypeEnum.MUTABLE, payload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        Thread.sleep(3000);

        // Step #3: Get documents count
        Request countRequest = new Request("GET",
                BaseElasticSearchClient.getIndexByType(ESTypeEnum.MUTABLE) + "/_count");
        Response countResponse = restHighLevelClient.getLowLevelClient().performRequest(countRequest);
        System.out.println("***** Number of indexed documents: " + EntityUtils.toString(countResponse.getEntity()));

        // Step #4: Get dnpUser document
        Request getRequest = new Request("GET",
                BaseElasticSearchClient.getIndexByType(ESTypeEnum.MUTABLE) + "/_doc/dnpUser123");
        Response getResponse = restHighLevelClient.getLowLevelClient().performRequest(getRequest);
        System.out.println("***** dnpUser indexed document *********");
        printPrettyJson(EntityUtils.toString(getResponse.getEntity()));

        // Step #5: Search dnpUser documents
        QueryObject dnpUserQueryObject = QueryObject.builder(
                "dnpUser",
                "john")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse dnpUserSearchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, dnpUserQueryObject).blockingGet();
        assertEquals(1, dnpUserSearchResponse.getHits().getTotalHits().value);
        System.out.println("***** dnpUser search result *********");
        printPrettyJson(dnpUserSearchResponse.getHits().getAt(0).getSourceAsString());

        // Step #5: Search dnpHike documents
        QueryObject dnpHikeQueryObject = QueryObject.builder(
                "dnpHike",
                "pulpit")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse dnpHikeSearchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, dnpHikeQueryObject).blockingGet();
        assertEquals(1, dnpHikeSearchResponse.getHits().getTotalHits().value);
        System.out.println("***** dnpHike search result *********");
        printPrettyJson(dnpHikeSearchResponse.getHits().getAt(0).getSourceAsString());

        // Step #5: Search documents with invalid schema param
        QueryObject dnpQueryObject = QueryObject.builder(
                "dnp",
                "pulpit")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse dnpSearchResponse = elasticsearchClientRx.search(ESTypeEnum.MUTABLE, dnpQueryObject).blockingGet();
        assertEquals(0, dnpSearchResponse.getHits().getTotalHits().value);

    }


    private Single<BulkResponse> indexWithoutSchemaValidation(ESTypeEnum indexType, List<String> payload) {
        return Single.fromCallable(() -> {
            BulkRequest request = new BulkRequest();
            payload.stream()
                    .map(mitem -> {
                        JsonObject jsonitem = JsonObject.fromJson(mitem).get();
                        return new IndexRequest(BaseElasticSearchClient.getIndexByType(indexType))
                                .source(mitem, XContentType.JSON)
                                .id(String.format("%s%s", jsonitem.getString("schemaId"), jsonitem.getString("id")))
                                .opType(DocWriteRequest.OpType.INDEX);
                    }).forEachOrdered(request::add);
            return request;
        }).flatMap(request -> restHighLevelClientRx.rxBulkAsync(request, RequestOptions.DEFAULT));
    }

    private void printPrettyJson(String inputJson) {
        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        JsonParser jp = new JsonParser();
        JsonElement je = jp.parse(inputJson);
        String prettyJsonString = gson.toJson(je);

        System.out.println(prettyJsonString);
    }

}