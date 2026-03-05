package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESLogicalOperatorEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.Query;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.context.worldview.elasticsearch.TypeAheadQuery;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.metadatamanager.getcustomandbasetypeschemaresponsev6.ActionBatchGetSchemaDetailsSubTypesTypeDef;
import com.tracelink.dnp.pojos.opensearchmanager.opensearchbulkrequestv2.OpensearchManagerOpensearchBulkRequestV2;
import com.tracelink.dnp.pojos.opensearchmanager.opensearchbulkrequestv2.OpensearchPayload;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.ElasticsearchMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchCoreClientFactory;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.SemanticSearchToOpenSearchQueryConverter;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchValidationException;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.ode.clients.SmdmRedisClient;
import com.tracelink.ode.pojos.SmdmRedisSchemaEntry;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.security.AccessControlHelper;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.rest.RestStatus;
import org.json.JSONException;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.BDDMockito;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.client.RestClient;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.client.indices.GetMappingsResponse;
import org.opensearch.client.indices.rollover.RolloverRequest;
import org.opensearch.client.indices.rollover.RolloverResponse;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.metrics.Avg;
import org.opensearch.testcontainers.OpensearchContainer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.utility.DockerImageName;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_DOCKER_IMAGE;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_PASSWORD;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_USERNAME;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.COMPLEX_RFT_PROPERTIES_PATTERN;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_23634_STRIP_OFF_NON_INDEXED_FIELDS;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_4717_OPENSEARCH_BATCH_PROCESSING;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_67844_DISABLE_UNBOUNDED_QUERIES_FOR_WRITE_ONCE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_CREATE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_UPDATE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Tests for the {@link ElasticsearchClientRxImpl} class
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*","com.sun.jna.*",           // JNA support
        "org.testcontainers.*",    // TestContainers
        "com.github.dockerjava.*", // Docker Java client
        "org.apache.http.*",       // HTTP client used by Docker
        "javax.net.*",             // Network operations
        "java.net.*",              // Network operations
        "sun.security.*",          // Security providers
        "javax.crypto.*"           // Crypto operations
})
@PrepareForTest({SchemasRepo.class, XContentFactory.class, ElasticsearchCoreClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchUtils.class, ElasticsearchClientRxImpl.class, FeatureToggleClient.class, TransportClientRxImpl.class, ResponseException.class, SubTypeUtils.class,
        ClientSchemaManager.class, SubTypeUtils.class, SmdmRedisClient.class, SemanticSearchToOpenSearchQueryConverter.class})
public class ElasticsearchClientRxImplTest extends WorldviewClientTestBase {

    @Rule
    public final TestName name = new TestName();

    private static org.opensearch.client.RestHighLevelClient restHighLevelClient;

    private static ElasticsearchClientRxImpl defaultElasticsearchClientRx;
    private static ElasticsearchClientRxImpl elasticsearchClientRxWithNoProcessNetwork;
    private static ElasticsearchClientRxImpl accessControlDisabledElasticsearchClientRx;
    private static ContextLogger contextLogger;
    private static final Vertx vertx = Vertx.vertx();
    private static OpensearchContainer container;
    private static ClientSchemaManager clientSchemaManager;
    private static ClientSchemaManager vdbClientSchemaManager;
    private static SolutionClient solutionClient;
    private static DnpContextRx dnpContextRx;
    private static ElasticsearchClientRxFactory elasticsearchClientRxFactory = mock(ElasticsearchClientRxFactory.class);
    private static RedisClient redisClientMock;
    private final List<String> defaultData = List.of(
            "/elasticsearch/data/dnpPlayer1.data.json",
            "/elasticsearch/data/dnpPlayer_withMultiplePartners.data.json",
            "/elasticsearch/data/dnpPlayer2.data.json",
            "/elasticsearch/data/dnpPlayer3.data.json",
            "/elasticsearch/data/testPersisterEngine20.json");

    public static List<String> defaultDataEsMappings = new ArrayList<>(List.of(
            ResourceUtils.loadResource("/elasticsearch/mappings/dnpPlayer.mapping.json"),
            ResourceUtils.loadResource("/elasticsearch/mappings/dnpPlayer_withMultiplePartners.mapping.json"),
            ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json"),
            ResourceUtils.loadResource("/elasticsearch/vdbMappings/testPersisterEngine20.mapping.json")
    ));

    private final List<String> defaultSubTypeData = List.of("/elasticsearch/data/dnpUserSubType_2.data.json");
    private final List<String> defaultMultiSubTypeData = List.of("/elasticsearch/data/dnpUserSubType_2.data.json",
            "/elasticsearch/data/dnpUserSubType_1.data.json");

    private String compartmentPrefix = defaultOwnerId + "_" + defaultAppName + "_" + defaultDataspace + "_";
    private final List<String> defaultKeys = List.of(
            compartmentPrefix + "dnpPlayer_00001",
            compartmentPrefix + "dnpPlayer_00002",
            compartmentPrefix + "dnpPlayer_00003",
            compartmentPrefix + "dnpPlayer_withMultiplePartners_12345",
            compartmentPrefix + "demo-motd:testPersisterEngine20_1-base-request");
    private final List<String> defaultKeysNested = List.of(
            compartmentPrefix + "tlqe:dnpUserWithNestedType_4564345345343535",
            compartmentPrefix + "tlqe:dnpUserWithNestedType_4564000353450");
    private final List<String> defaultKeysSubType = List.of(
            compartmentPrefix + "tlqe:dnpUser_34",
            compartmentPrefix + "tlqe:dnpUser_45623423424245",
            compartmentPrefix + "tlqe:dnpUser_12",
            compartmentPrefix + "tlqe:dnpUser_324",
            compartmentPrefix + "tlqe:dnpUser_sheetal_452342600000000",
            compartmentPrefix + "tlqe:dnpUser_sheetal_4523426000000045450");


    private static final String defaultAppName = "datamesh-pipeline-manager";
    private static final String defaultDataspace = "default";
    private static final String defaultOwnerId = "00000000-0000-0000-0000-000000000000";
    private static final String defaultContextualOwnerId = "contextualOwnerId";
    private static final String defaultPartnerNetworkNodeId = "partnerNetworkNodeId1";
    private static final String partnerNetworkNodeId3 = "partnerNetworkNodeId3";
    private static final String partnerNetworkNodeId6 = "partnerNetworkNodeId6";
    private static final String defaultProcessNetworkId = "processNetworkId1";
    private static final String defaultSolutionId = "defaultSolutionId";

    public static List<String> schemas = List.of(
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpPlayer.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/additional_schemas/dnpPlayer.schemaVersion2.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpCity.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/tlqe:dnpUser.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpNoMapping.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser1.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike_withMultiplePartners.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpPlayer_withMultiplePartners.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/testPersisterEngine20.schema.json"));

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticsearchClientRxImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        container = new OpensearchContainer(DockerImageName.parse(ELASTICSEARCH_DOCKER_IMAGE));
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new org.opensearch.client.RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);
        String elasticsearchEndpoint = container.getHttpHostAddress();

        // Create elasticsearch indices
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE,  elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE, false, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.VECTOR, false, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);

        String mutableIndexName = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE);
        GetIndexRequest mutableIndexGetRequest = new GetIndexRequest(mutableIndexName);
        assertTrue(restHighLevelClient.indices().exists(mutableIndexGetRequest, RequestOptions.DEFAULT));

        String vectorIndexName = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.VECTOR);
        GetIndexRequest vectorIndexGetRequest = new GetIndexRequest(vectorIndexName);
        assertTrue(restHighLevelClient.indices().exists(vectorIndexGetRequest, RequestOptions.DEFAULT));

        clientSchemaManager = PowerMockito.spy(new ClientSchemaManager(SchemaType.ELASTICSEARCH));
        PowerMockito.doReturn(Try.success(null)).when(clientSchemaManager).rotCheckAndValidateData(nullable(Schema.class), nullable(JsonNode.class), anyBoolean(), nullable(String.class),
                nullable(String.class), nullable(String.class), nullable(String.class), anyBoolean());

        loadClientSchemaManager(clientSchemaManager);
        vdbClientSchemaManager = loadVdbClientSchemaManager();

        //create the module context
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);

        // default setting for ES client, if need to test things like access control with different ownerId
        // or token membership, please create an ES client with different params
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(defaultAppName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(defaultDataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(defaultOwnerId);
        Mockito.when(eventHeaders.contextualOwner()).thenReturn(defaultContextualOwnerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn("e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a");

        WvAccessControls ownerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        // init metric registry
        initWorldviewMetricRegistryMock(moduleContext);

        solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id())
                .thenReturn(defaultSolutionId);

        when(elasticsearchClientRxFactory.getElasticsearchClient()).thenReturn(restHighLevelClient);

        when(elasticsearchClientRxFactory.getElasticsearchClient(anyBoolean())).thenReturn(restHighLevelClient);

        dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.solution()).thenReturn(solutionClient);
        ContextLogger logger = Mockito.mock(ContextLogger.class);
        Mockito.when(dnpContextRx.log()).thenReturn(logger);
        TransportClientRx transportClientRxMock = mock(TransportClientRx.class);
        Mockito.when(transportClientRxMock.events()).thenReturn(mock(EventClientRx.class));
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRxMock);

        // Default FF behavior, please mock at individual method test if needs a different behavior
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(
                FeatureToggleClient.check(eq(TL_4717_OPENSEARCH_BATCH_PROCESSING), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(false);
        PowerMockito.when(
                FeatureToggleClient.check(eq(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);

        redisClientMock = Mockito.mock(RedisClient.class);
        Mockito.when(redisClientMock.init()).thenReturn(Single.just(mock(TLRedisClient.class)));

        // default client is owner membership with linking enabled and process network of "e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a"
        defaultElasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                vdbClientSchemaManager,
                ownerWvAccessControlsMock,
                restHighLevelClient,
                worldviewMetricRegistryMock,
                redisClientMock,
                dnpContextRx,
                elasticsearchClientRxFactory));

        EventHeaders eventHeadersWithNoProcessNetwork = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersWithNoProcessNetwork.appName()).thenReturn(defaultAppName);
        Mockito.when(eventHeadersWithNoProcessNetwork.dataSpace()).thenReturn(defaultDataspace);
        Mockito.when(eventHeadersWithNoProcessNetwork.ownerId()).thenReturn(defaultOwnerId);
        Mockito.when(eventHeadersWithNoProcessNetwork.contextualOwner()).thenReturn(defaultContextualOwnerId);

        // This is similar to default client but this one is WITHOUT process network i.e. only app/service linking
        elasticsearchClientRxWithNoProcessNetwork = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeadersWithNoProcessNetwork),
                clientSchemaManager,
                vdbClientSchemaManager,
                ownerWvAccessControlsMock,
                restHighLevelClient,
                worldviewMetricRegistryMock,
                redisClientMock,
                dnpContextRx,
                elasticsearchClientRxFactory));

        WvAccessControls disabledWvAccessControlMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                true,
                Sets.newHashSet(),
                contextLogger,
                true
        );

        accessControlDisabledElasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeadersWithNoProcessNetwork),
                clientSchemaManager,
                vdbClientSchemaManager,
                disabledWvAccessControlMock,
                restHighLevelClient,
                worldviewMetricRegistryMock,
                redisClientMock,
                dnpContextRx,
                elasticsearchClientRxFactory));

        mockCustomizationFromRedis(defaultElasticsearchClientRx, clientSchemaManager);
        mockCustomizationFromRedis(accessControlDisabledElasticsearchClientRx, clientSchemaManager);

        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext, contextLogger))
                .willReturn(Mockito.mock(AwsHub.class));
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        /***
         * Mock the return value from SchemasRepo. When getting ES base mapping from ElasticsearchCustomizationCache and
         * the mapping is not in the cache, we will get the mapping from SchemasRepo.
         */
        PowerMockito.spy(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        BDDMockito.given(SchemasRepo.getInstance(nullable(Vertx.class), any()))
                .willReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsWithSchemaInfo(defaultAppName)).thenReturn(List.of(
                Triple.of("dnpPlayer_withMultiplePartners", 1,
                        ResourceUtils.loadResource("/elasticsearch/mappings/dnpPlayer_withMultiplePartners.mapping.json")),
                Triple.of("tlqe:dnpUser", 1,
                        ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json")),
                Triple.of("dnpPlayer", 1,
                        ResourceUtils.loadResource("/elasticsearch/mappings/dnpPlayer.mapping.json")),
                Triple.of("dnpPlayer", 2,
                        ResourceUtils.loadResource("/elasticsearch/mappings/dnpPlayer.mapping.json")),
                Triple.of("tlqe:dnpCity", 1,
                        ResourceUtils.loadResource("/elasticsearch/mappings/dnpCity.mapping.json")),
                Triple.of("tlqe:dnpHike", 1,
                        ResourceUtils.loadResource("elasticsearch/mappings/dnpHike.mapping.json")),
                Triple.of("demo-motd:testPersisterEngine20", 1,
                        ResourceUtils.loadResource("elasticsearch/vdbMappings/testPersisterEngine20.mapping.json"))
                )
        );

        var testMapping = BaseElasticsearchClientTest.getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, defaultAppName, contextLogger))
                .willReturn(testMapping);
        ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, testMapping, false, false);
        GetMappingsRequest getMappingsRequest = new GetMappingsRequest().indices(BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE));
        GetMappingsResponse getMappingsResponse = restHighLevelClient.indices().getMapping(getMappingsRequest, RequestOptions.DEFAULT);
        assertEquals(1, getMappingsResponse.mappings().size());
    }

    @Before
    public void beforeEach() throws Exception {
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(
                        FeatureToggleClient.check(eq(TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);
        PowerMockito.when(
                        FeatureToggleClient.check(eq(TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING + "_" + defaultAppName), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);
        System.setProperty("elasticsearch.unit.testing", "true");
        PowerMockito.mockStatic(ElasticsearchCoreClientFactory.class);
        BDDMockito.given(ElasticsearchCoreClientFactory.getElasticsearchEndpoint(Mockito.any(AwsClientConfiguration.class)))
                .willReturn("http://" + container.getHttpHostAddress());

        // Mock static SemanticSearchToOpenSearchQueryConverter.getEmbeddings
        // Default mock to returns flat array-of-arrays (3 vectors, each with 8 floats)
        // This matches what transformFlatVectorArray expects: [[v1..v8], [v1..v8], [v1..v8]]
        PowerMockito.mockStatic(SemanticSearchToOpenSearchQueryConverter.class);
        PowerMockito.when(SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), anyString()))
                .thenReturn(Single.just(buildMockEmbedding(3, 8)));
    }

    @AfterClass
    public static void after() {
        container.stop();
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
                doc.put("schemaVersion", 1);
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
            });
            return docs;
        }
    }

    public static void loadClientSchemaManager(ClientSchemaManager clientSchemaManager) throws Exception {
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
        String dnpUserSubtype = ResourceUtils.loadResource(
                "/elasticsearch/schemas/tlqe:dnpUser.schema.json");
        String dnpUserNested = ResourceUtils.loadResource(
                "/elasticsearch/schemas/dnpUser1.schema.json");
        schemas.add(playerSchemaStr);
        schemas.add(citySchemaStr);
        schemas.add(dnpUserSchemaStr);
        schemas.add(dnpHikeSchemaStr);
        schemas.add(dnpNoMappingSchemaStr);
        schemas.add(dnpUserSubtype);
        schemas.add(dnpUserNested);
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/tlqe:dnpUser.schema.json"));
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike_withMultiplePartners.schema.json"));
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/dnpPlayer_withMultiplePartners.schema.json"));
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/testPersisterEngine20.schema.json"));

        clientSchemaManager.loadSchema(clientSchemaManager.toRegistryInfoList(schemas).get());
        clientSchemaManager.loadSchema(clientSchemaManager.toRegistryInfoList(List.of(playerVersion2SchemaStr)).get());
    }

    public static ClientSchemaManager loadVdbClientSchemaManager() throws Exception {
        // initialize the schema validator
        ClientSchemaManager vdbClientSchemaManager = new ClientSchemaManager(SchemaType.VECTOR);
        List<String> vdbSchemas = new ArrayList<>();

        // load the schemas for these tests
        String vdbSchema = ResourceUtils.loadResource(
                "/elasticsearch/schemas/testPersisterEngine20.schema.json");
        String vdbSubTypeSchema = ResourceUtils.loadResource(
                "/elasticsearch/schemas/testPersisterEngineSubType.schema.json");
        vdbSchemas.add(vdbSchema);
        vdbSchemas.add(vdbSubTypeSchema);

        vdbClientSchemaManager.loadSchema(vdbClientSchemaManager.toRegistryInfoList(vdbSchemas).get());
        return vdbClientSchemaManager;
    }

    public static void mockCustomizationFromRedis(ElasticsearchClientRxImpl esClient, ClientSchemaManager clientSchemaManager) throws Exception {
        PowerMockito.doAnswer(invocation -> {
            TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
            String schemaId = invocation.getArgument(1);
            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            List<String> schemasMatched = new ArrayList<>();
            for (String schemaStr : schemas) {
                com.fasterxml.jackson.databind.JsonNode schema = mapper.readTree(schemaStr);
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
    public void testOpenSearchBatchProcessing() throws Exception {
        // Step #1: Index documents
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> payload = List.of(dnpUserData);
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(
                FeatureToggleClient.check(eq(TL_4717_OPENSEARCH_BATCH_PROCESSING), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);
        Single<BulkResponse> indexResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        TransportClientRxImpl transportClientRx = mock(TransportClientRxImpl.class);
        EventClientRxImpl eventClientRx = mock(EventClientRxImpl.class);
        when(transportClientRx.events()).thenReturn(eventClientRx);
        mockStatic(TransportClientRxImpl.class);
        whenNew(TransportClientRxImpl.class).withAnyArguments().thenReturn(transportClientRx);
        when(dnpContextRx.transport()).thenReturn(transportClientRx);
        when(dnpContextRx.transport().messages()).thenReturn(spy(MessageClientRx.class));
        when(dnpContextRx.transport().messages().publishFact(anyString(), any(OpensearchManagerOpensearchBulkRequestV2.class),
                any(MessageOptions.class))).thenReturn(Completable.complete());
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        assertEquals("00000000-0000-0000-0000-000000000000_datamesh-pipeline-manager_default_tlqe:dnpUser_123",
                indexResponse.blockingGet().getItems()[0].getResponse().getId());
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

        Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals(0, results.get(Boolean.FALSE).size());
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpCity_12345"));
    }


    @Test
    public void testIndexCityData() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("elasticsearch/data/ma_cities.csv");
        List<JsonNode> docx = readCSVIntoElasticsearchData(num_to_index, in, "tlqe:dnpCity");
        List<String> docs = docx.stream().map(JsonNode::toString).collect(Collectors.toList());

        Single<BulkResponse> response = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, docs);
        BulkResponse bulkResponse = response.blockingGet();

        Assert.assertNotNull(bulkResponse);
        assertFalse(bulkResponse.hasFailures());
        Assert.assertEquals(bulkResponse.getItems().length, num_to_index);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testIndexCityDataWithBadData() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        int num_to_index = 10;
        InputStream in = this.getClass().getClassLoader()
                .getResourceAsStream("elasticsearch/data/ma_cities.csv");
        List<JsonNode> docx = readCSVIntoElasticsearchData(num_to_index, in, "tlqe:dnpCity");
        List<String> docs = docx.stream().map(JsonNode::toString).collect(Collectors.toList());

        //misformat item by replacing ," with ,'
        String BAD_JSON = ",'";
        docs.set(4, docs.get(4).replace(",\"", BAD_JSON));

        Try<BulkResponse> indexAction = Try.of(() -> defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, docs)
                .blockingGet());

        assertException(indexAction, Exception.class, "Failed to convert string input to json object");

    }

    /***
     * This unit test verifies that enabling the feature flag will start throwing exceptions on the unbounded/traditional
     * search API for write once.
     */
    @Test
    public void testWriteOnceSearchWithoutDateRange_disableFeatureFlagTrue() {
        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer",
                        "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(
                        FeatureToggleClient.check(eq(TL_67844_DISABLE_UNBOUNDED_QUERIES_FOR_WRITE_ONCE),
                                anyBoolean(),
                                any(DnpContextRx.class)))
                .thenReturn(true);
        Single<SearchResponse> searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.WRITE_ONCE, queryObject);
        searchResponse.test().assertErrorMessage("Unbounded search queries "
                + "against WRITE_ONCE are now disabled, "
                + "please use the searchWithinDateRange API instead.");
    }

    /***
     * This unit test verifies that disabling the feature flag will execute the write once queries against the last one week
     * even when the write once query arrives for non date range traditional search.
     */
    @Ignore("This will be fixed by PR on TL-89549")
    @Test
    public void testWriteOnceSearchWithoutDateRange_disableFeatureFlagFalse() throws Exception {
        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer",
                        "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(
                        FeatureToggleClient.check(eq(TL_67844_DISABLE_UNBOUNDED_QUERIES_FOR_WRITE_ONCE),
                                anyBoolean(),
                                any(DnpContextRx.class)))
                .thenReturn(false);


        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.WRITE_ONCE, queryObject).blockingGet();
        verify(defaultElasticsearchClientRx)
                .search(eq(ESIndexTypeEnum.WRITE_ONCE),
                        eq(queryObject), anyLong(), anyLong());
        ArgumentCaptor<Long> longCaptorFrom = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<Long> longCaptorTo = ArgumentCaptor.forClass(Long.class);
        verify(defaultElasticsearchClientRx).search(eq(ESIndexTypeEnum.WRITE_ONCE),
                eq(queryObject), longCaptorFrom.capture(), longCaptorTo.capture());
        Long expectedToDateTime = ZonedDateTime
                .now(TimeZone.getTimeZone("UTC").toZoneId())
                .toInstant()
                .toEpochMilli();
        Long expectedFromDateTime = ZonedDateTime
                .now(TimeZone.getTimeZone("UTC").toZoneId())
                .minusDays(7)
                .toInstant()
                .toEpochMilli();
        System.out.println("expectedFromDateTime: " + expectedFromDateTime + " longCaptorFrom.getValue(): " + longCaptorFrom.getValue());

        //Expected and actual values might differ by around a couple of seconds taken to execute the unit test method itself
        assertTrue(expectedFromDateTime - longCaptorFrom.getValue() < 6000);
        assertTrue(expectedToDateTime - longCaptorTo.getValue() < 6000);
    }

    @Test
    public void testSearchWithLinkingOff() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                false,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, null);

        loadData(elasticsearchClientRx, defaultData);
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        deleteData(elasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchAccessControl_IndexedDocumentIsReturned_BasedOnFkPartnerNodeIds() throws Exception {
        //A partner indexes 2 documents, one matches "Carlos OR Moya", other doesn't match "Carlos OR Moya".
        //Then searches on these documents, and successfully is able to fetch the Carlos or Moya document.
        //This UT tests the Access Control related to fkPartnerNodeIds
        System.out.println("***** " + name.getMethodName() + " *****");
        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                        partnerNetworkNodeId3, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, defaultProcessNetworkId);

        List<String> multiplePartnerData = List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners.data.json",
                "/elasticsearch/data/dnpPlayer1_withMultiplePartners2.data.json");
        loadData(elasticsearchClientRx, multiplePartnerData);
        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer_withMultiplePartners",
                        "dnpPlayer_withMultiplePartners.firstName:Carlos OR dnpPlayer_withMultiplePartners.lastName:Moya")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        List<String> keysToDelete = List.of(compartmentPrefix + "dnpPlayer_withMultiplePartners_00001",
                compartmentPrefix + "dnpPlayer_withMultiplePartners_00002");
        deleteData(elasticsearchClientRx, keysToDelete);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchAccessControl_IndexedDocumentIsReturned_BasedOnFkPartnerNodeId() throws Exception {
        //A partner indexes 2 documents, one matches "Carlos OR Moya", other doesn't match "Carlos OR Moya".
        //Then searches on these documents, and successfully is able to fetch the Carlos or Moya document.
        //This UT tests the Access Control related to fkPartnerNodeId
        System.out.println("***** " + name.getMethodName() + " *****");
        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                        defaultPartnerNetworkNodeId, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, defaultProcessNetworkId);

        List<String> multiplePartnerData = List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners.data.json",
                "/elasticsearch/data/dnpPlayer1_withMultiplePartners2.data.json");
        loadData(elasticsearchClientRx, multiplePartnerData);
        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer_withMultiplePartners",
                        "Carlos OR Moya")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        List<String> partner1Keys = List.of(compartmentPrefix + "dnpPlayer_withMultiplePartners_00001",
                compartmentPrefix + "dnpPlayer_withMultiplePartners_00002");
        deleteData(elasticsearchClientRx, partner1Keys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchAccessControl_DocumentIndexedByOnePartnerNotReturnedForSecondPartner() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        WvAccessControls wvAccessControlsPartner1 = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                        partnerNetworkNodeId3, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRxPartner1 = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControlsPartner1, defaultProcessNetworkId);

        List<String> partner1Data = List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners.data.json",
                "/elasticsearch/data/dnpPlayer1_withMultiplePartners2.data.json");
        loadData(elasticsearchClientRxPartner1, partner1Data);

        WvAccessControls wvAccessControlsPartner2 = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                        partnerNetworkNodeId6, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRxPartner2 = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControlsPartner2, defaultProcessNetworkId);

        List<String> partner2Data = List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners3.data.json",
                "/elasticsearch/data/dnpPlayer1_withMultiplePartners4.data.json");
        loadData(elasticsearchClientRxPartner2, partner2Data);

        //Carlos OR Moya are contained in one doc indexed by partner1 AND
        //its contained in one doc indexed by partner2, but access control should only return 1 doc for partner2.
        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer_withMultiplePartners",
                        "Carlos OR Moya")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRxPartner2.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        //verify the correct doc is returned.
        assertEquals("00003", searchResponse.getHits().getHits()[0].getSourceAsMap().get("id"));

        List<String> partner1Keys = List.of(compartmentPrefix + "dnpPlayer_withMultiplePartners_00001",
                compartmentPrefix + "dnpPlayer_withMultiplePartners_00002");
        List<String> partner2Keys = List.of(compartmentPrefix + "dnpPlayer_withMultiplePartners_00003",
                compartmentPrefix + "dnpPlayer_withMultiplePartners_00004");
        deleteData(elasticsearchClientRxPartner1, partner1Keys);
        deleteData(elasticsearchClientRxPartner2, partner2Keys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchAccessControl_DocumentIndexedByOnePartnerCannotBeDeletedBySecondPartner() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        WvAccessControls wvAccessControlsPartner1 = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                        partnerNetworkNodeId3, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRxPartner1 = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControlsPartner1, defaultProcessNetworkId);

        List<String> partner1Data = List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners.data.json",
                "/elasticsearch/data/dnpPlayer1_withMultiplePartners2.data.json");
        loadData(elasticsearchClientRxPartner1, partner1Data);

        WvAccessControls wvAccessControlsPartner2 = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                        partnerNetworkNodeId6, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRxPartner2 = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControlsPartner2, defaultProcessNetworkId);

        List<String> partner2Data = List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners3.data.json",
                "/elasticsearch/data/dnpPlayer1_withMultiplePartners4.data.json");
        loadData(elasticsearchClientRxPartner2, partner2Data);

        //Carlos OR Moya are contained in one doc indexed by partner1 AND
        //its contained in one doc indexed by partner2, but access control should only return 1 doc for partner2.
        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer_withMultiplePartners",
                        "Carlos OR Moya")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = elasticsearchClientRxPartner2.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        //verify the correct doc is returned.
        assertEquals("00003", searchResponse.getHits().getHits()[0].getSourceAsMap().get("id"));
        List<String> partner1Keys = List.of(compartmentPrefix + "dnpPlayer_withMultiplePartners_00001",
                compartmentPrefix + "dnpPlayer_withMultiplePartners_00002");
        List<String> partner2Keys = List.of(compartmentPrefix + "dnpPlayer_withMultiplePartners_00003",
                compartmentPrefix + "dnpPlayer_withMultiplePartners_00004");

        deleteData(elasticsearchClientRxPartner2, partner2Keys);
        //Sleep after delete.
        Thread.sleep(1000);

        SearchResponse searchResponseAfterDelete = elasticsearchClientRxPartner2.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        assertEquals(0, searchResponseAfterDelete.getHits().getTotalHits().value);



        try {
            //Now try deleting partner1 keys from partner2 instance.
            deleteData(elasticsearchClientRxPartner2, partner1Keys);
            fail("Partner2 shouldn't be able to delete partner1 documents");
        } catch (Exception ex) {
            System.out.println("We correctly failed to delete data");
        }

        //after partner2 tries deleting partner1's data, we're now searching from partner1's instance for their own partner1 data.
        SearchResponse searchResponsePartner1SearchAfterPartner2Delete = elasticsearchClientRxPartner1
                .search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponsePartner1SearchAfterPartner2Delete.getHits().getTotalHits().value);
        //verify the original doc is not deleted but actually returned.
        assertEquals("00001", searchResponsePartner1SearchAfterPartner2Delete
                .getHits().getHits()[0].getSourceAsMap().get("id"));

    }

    @Test
    public void testSearchAccessControl_DocumentIndexedByOneOwner_CanOnlyBeAccessedByRespectivePartner() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        WvAccessControls wvAccessControlsOwner = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName
                        ,defaultProcessNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRxOwner = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControlsOwner, defaultProcessNetworkId);

        //Owner indexes data that's shared between partner1 and partner2.
        List<String> partner1Data = List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners.data.json",
                "/elasticsearch/data/dnpPlayer1_withMultiplePartners2.data.json");
        loadData(elasticsearchClientRxOwner, partner1Data);
        List<String> partner2Data = List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners3.data.json",
                "/elasticsearch/data/dnpPlayer1_withMultiplePartners4.data.json");
        loadData(elasticsearchClientRxOwner, partner2Data);

        WvAccessControls wvAccessControlsPartner1 = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                        partnerNetworkNodeId3, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRxPartner1 = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControlsPartner1, defaultProcessNetworkId);

        WvAccessControls wvAccessControlsPartner2 = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                        partnerNetworkNodeId6, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRxPartner2 = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControlsPartner2, defaultProcessNetworkId);


        //Carlos OR Moya are contained in one doc indexed by partner1 AND
        //its contained in one doc indexed by partner2, but access control should only return 1 doc for partner2.
        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer_withMultiplePartners",
                        "Carlos OR Moya")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();

        //Owner can access 2/4 documents - that matches the criteria.
        SearchResponse searchResponse = elasticsearchClientRxOwner.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);

        //Partner1 can access 1/4 document that matches the above criteria and is shared specifically with them.
        SearchResponse searchResponsePartner1 = elasticsearchClientRxPartner1
                .search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponsePartner1.getHits().getTotalHits().value);
        //verify the correct doc is returned.
        assertEquals("00001", searchResponsePartner1.getHits().getHits()[0].getSourceAsMap().get("id"));


        //Partner2 can access 1/4 document that matches the above criteria and is shared specifically with them.
        SearchResponse searchResponsePartner2 = elasticsearchClientRxPartner2
                .search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponsePartner2.getHits().getTotalHits().value);
        //verify the correct doc is returned.
        assertEquals("00003", searchResponsePartner2
                .getHits().getHits()[0].getSourceAsMap().get("id"));

    }

    /**
     * Unit test to verify that searching within a date range with toDate greater than fromDate
     * throws the expected exception {@link BadRequestException}.
     *
     * @throws Exception if an error occurs during the test execution
     */
    @Ignore("This will be fixed by PR on TL-89549")
    @Test
    public void testSearchWithinDateRangeToDateGreaterThanFromDate() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                false,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, null);

        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer",
                        "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();

        long toDate = 1685602376000L; // Thursday, 1 June 2023 06:52:56
        long fromDate = 1704080322000L; // Monday, 1 January 2024 03:38:42

        elasticsearchClientRx.searchWithinDateRange(ESIndexTypeEnum.WRITE_ONCE, queryObject, fromDate, toDate)
                .test().awaitCount(1)
                .assertFailureAndMessage(BadRequestException.class, "Search failed: " +
                        "fromDocumentCreationUTCTimestampInMS cannot be greater than toDocumentCreationUTCTimestampInMS.");
    }

    /**
     * Unit test to verify that searching within a date range with fromDate greater than current date
     * throws the expected exception {@link BadRequestException}.
     *
     * @throws Exception if an error occurs during the test execution
     */
    @Ignore("This will be fixed by PR on TL-89549")
    @Test
    public void testSearchWithinDateRangeFromDateGreaterThanCurrentDate() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                false,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, null);


        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer",
                        "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();

        long toDate = 1685602376000L; // Thursday, 1 June 2023 06:52:56
        // Get the current UTC time in milliseconds
        long currentMillis = Instant.now().toEpochMilli();
        // Add one day to the current time to get future date
        long oneDayLaterMillis = Instant.ofEpochMilli(currentMillis)
                .plus(1, ChronoUnit.DAYS)
                .toEpochMilli();
        long fromDate = oneDayLaterMillis;

        elasticsearchClientRx.searchWithinDateRange(ESIndexTypeEnum.WRITE_ONCE, queryObject, toDate, fromDate)
                .test().awaitCount(1)
                .assertFailureAndMessage(BadRequestException.class, "Search failed: " +
                        "toDocumentCreationUTCTimestampInMS cannot be greater than today's date.");
    }

    /**
     * Unit test to verify that searching within a date range on an unsupported index (mutable)
     * throws the expected exception {@link BadRequestException}.
     *
     * @throws Exception if an error occurs during the test execution
     */
    @Test
    public void testSearchWithinDateRangeUnsupportedIndex() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                false,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, null);

        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer",
                        "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();

        long toDate = 1685602376000L; // Thursday, 1 June 2023 06:52:56
        long fromDate = 1704080322000L; // Monday, 1 January 2024 03:38:42

        elasticsearchClientRx.searchWithinDateRange(ESIndexTypeEnum.MUTABLE, queryObject, toDate, fromDate)
                .test().awaitCount(1)
                .assertFailureAndMessage(BadRequestException.class, "searchWithinDateRange API " +
                        "is only supported for WRITE_ONCE index type.");
    }

    @Test
    public void testSearchWithLinkingOffAsPartner() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        testSearchWithLinkingOffAsPartner(false, Sets.newHashSet());
    }

    @Test
    public void testSearchWithLinkingOnWithLinkingOffListAsPartner() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        testSearchWithLinkingOffAsPartner(true, Sets.newHashSet("dnpPlayer"));
    }

    public void testSearchWithLinkingOffAsPartner(boolean isLinkingOn, Set<String> linkingOffObjectTypes) throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        WvAccessControls partner1WvAccessControl = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName, "partnerNetworkNodeId1", defaultProcessNetworkId),
                isLinkingOn,
                linkingOffObjectTypes,
                contextLogger);

        ElasticsearchClientRx partner1ElasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, partner1WvAccessControl, null);

        loadData(partner1ElasticsearchClientRx, List.of(
                "/elasticsearch/data/dnpPlayer2.data.json",
                "/elasticsearch/data/dnpPlayer3.data.json"));
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = partner1ElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();

        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        deleteData(partner1ElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchAsPartner() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        WvAccessControls partner1WvAccessControl = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName, "partnerNetworkNodeId1", defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx partner1ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace, defaultOwnerId, partner1WvAccessControl, null);

        WvAccessControls partner2WvAccessControl = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName, "partnerNetworkNodeId2", defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx partner2ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace, defaultOwnerId, partner2WvAccessControl, null);

        loadData(partner1ElasticsearchClientRx, List.of(
                "/elasticsearch/data/dnpPlayer1.data.json",
                "/elasticsearch/data/dnpPlayer2.data.json"));
        loadData(partner2ElasticsearchClientRx, List.of("/elasticsearch/data/dnpPlayer3.data.json"));

        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();

        SearchResponse searchResponse = partner1ElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(partner1ElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00001", compartmentPrefix + "dnpPlayer_00002"));
        deleteData(partner2ElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00003"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchWithProcessNetworkId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        WvAccessControls wvAccessControlsMock1 = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName, defaultPartnerNetworkNodeId, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx process1ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace, defaultOwnerId, wvAccessControlsMock1, defaultProcessNetworkId);

        loadData(process1ElasticsearchClientRx, List.of("/elasticsearch/data/dnpHike2.data.json"));

        QueryObject queryObject = QueryObject.builder(
                "tlqe:dnpHike",
                "(Cinque Terre)")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = process1ElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(process1ElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpHike_456"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchWithNonMatchingOwnerId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        loadData(defaultElasticsearchClientRx, defaultData);

        String nonMatchingOwnerId = "00000000";
        WvAccessControls owner2WvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(nonMatchingOwnerId, defaultAppName, null, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );
        ElasticsearchClientRxImpl owner2ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace, nonMatchingOwnerId, owner2WvAccessControls, null);

        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = owner2ElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }


    @Test
    public void testSearchWithPagination() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        loadData(defaultElasticsearchClientRx, defaultData);
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(0)
                .withResultSize(1)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(1, searchResponse.getHits().getHits().length);

        QueryObject queryObject2 = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(1)
                .withResultSize(1)
                .build();

        SearchResponse searchResponse2 = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject2).blockingGet();
        assertEquals(1, searchResponse2.getHits().getHits().length);

        QueryObject queryObject3 = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(0)
                .withResultSize(3)
                .build();
        SearchResponse searchResponse3 = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject3).blockingGet();
        assertEquals(2, searchResponse3.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 3, 0);
    }

    @Test
    public void testSearchWithIncludeFields() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        loadData(defaultElasticsearchClientRx, defaultData);
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville OR Moya")
                .withIncludeFields(new String[]{"dnpPlayer.firstName", "dnpPlayer.age"})
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(3, searchResponse.getHits().getTotalHits().value);
        System.out.println(searchResponse.getHits().getHits()[0].getSourceAsString());
        assertNotNull(((HashMap<String, Object>) searchResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("age"));
        assertNotNull(((HashMap<String, Object>) searchResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("firstName"));
        assertNull(((HashMap<String, Object>) searchResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("phone"));
        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchWithExcludeFields() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        loadData(defaultElasticsearchClientRx, defaultData);
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville OR Moya")
                .withExcludeFields(new String[]{"dnpPlayer.firstName", "dnpPlayer.age"})
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(3, searchResponse.getHits().getTotalHits().value);
        System.out.println(searchResponse.getHits().getHits()[0].getSourceAsString());
        assertNotNull(((HashMap<String, Object>) searchResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("phone"));
        assertNotNull(((HashMap<String, Object>) searchResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("lastName"));
        assertNull(((HashMap<String, Object>) searchResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("age"));
        assertNull(((HashMap<String, Object>) searchResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("firstName"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
        deleteData(defaultElasticsearchClientRx, defaultKeys);
    }

    @Test
    public void testSearchWithSearchAfter() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        loadData(defaultElasticsearchClientRx, defaultData);

        QueryObject queryPageOne = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Roddick OR Moya")
                .withSortingQuery("{ \"sort\":[{\"dnpPlayer.age\":\"asc\"}]}")
                .withResultFrom(0)
                .withResultSize(1)
                .build();
        SearchResponse pageOneResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryPageOne).blockingGet();
        assertEquals(38, ((HashMap<String, Object>) pageOneResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("age"));
        assertEquals(1, pageOneResponse.getHits().getHits().length);
        assertEquals("3 hits", pageOneResponse.getHits().getTotalHits().toString());

        var pageOneSortValues = pageOneResponse.getHits().getHits()[pageOneResponse.getHits().getHits().length - 1].getSortValues();
        assertArrayEquals(List.of(38, compartmentPrefix + "dnpPlayer_00002").toArray(), pageOneSortValues);

        QueryObject queryPageTwo = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Roddick OR Moya")
                .withSortingQuery("{\"sort\":[{\"dnpPlayer.age\":\"asc\"}]}")
                .withSearchAfter(pageOneSortValues)
                .withResultFrom(0)
                .withResultSize(1)
                .build();

        SearchResponse pageTwoResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryPageTwo).blockingGet();
        assertEquals(39, ((HashMap<String, Object>) pageTwoResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("age"));
        assertEquals(1, pageTwoResponse.getHits().getHits().length);
        assertEquals("3 hits", pageOneResponse.getHits().getTotalHits().toString());

        var pageTwoSortValues = pageTwoResponse.getHits().getHits()[pageOneResponse.getHits().getHits().length - 1].getSortValues();
        assertArrayEquals(List.of(39, compartmentPrefix + "dnpPlayer_00003").toArray(), pageTwoSortValues);


        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Ignore("This will be fixed by PR on TL-89549")
    @Test
    public void testSearchWithTermsAggregationOnKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        loadData(defaultElasticsearchClientRx, defaultData);
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .withAggregationQuery("{\"aggs\":{\"country\":{\"terms\":{\"field\":\"dnpPlayer.address.country.keyword\",\"size\": 3}}}}")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .withResultFrom(0)
                .withResultSize(0)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        Terms agg = searchResponse.getAggregations().get("country");
        assertEquals(2, agg.getBucketByKey("US").getDocCount());
        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Ignore("This will be fixed by PR on TL-89549")
    @Test
    public void testSearchWithMetricAggregation() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        loadData(defaultElasticsearchClientRx, defaultData);
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .withAggregationQuery("{\"aggs\": {\"avg_age\":{\"avg\":{\"field\":\"dnpPlayer.age\"}}}}")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        Avg agg = searchResponse.getAggregations().get("avg_age");
        assertEquals(38.5, agg.getValue(), 0);
        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchWithSorting() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        loadData(defaultElasticsearchClientRx, defaultData);
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville OR Moya")
                .withSortingQuery("{\"sort\":[{\"dnpPlayer.age\":\"asc\"}]}")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(3, searchResponse.getHits().getTotalHits().value);
        System.out.println(searchResponse.getHits().getHits()[0].getSourceAsString());
        assertEquals(38, ((HashMap<String, Object>) searchResponse.getHits().getHits()[0].getSourceAsMap().get("dnpPlayer")).get("age"));
        assertEquals(39, ((HashMap<String, Object>) searchResponse.getHits().getHits()[1].getSourceAsMap().get("dnpPlayer")).get("age"));
        assertEquals(44, ((HashMap<String, Object>) searchResponse.getHits().getHits()[2].getSourceAsMap().get("dnpPlayer")).get("age"));
        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test(expected = OpenSearchStatusException.class)
    public void testSearchFailedWhenWildCardDisabled() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(
                        FeatureToggleClient.check(eq(TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING),
                                anyBoolean(),
                                any(DnpContextRx.class)))
                .thenReturn(false);

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);
        var previousErrorCounts = getErrorCounts(OpenSearchStatusException.class, "400");

        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "*Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, false)
                .build();

        try {
            SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        } catch (Exception e) {
            // verify metrics
            verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 0, 1);
            verifyErrorCounts(OpenSearchStatusException.class, "400", previousErrorCounts, 1);
            throw e;
        }
    }

    @Test
    public void testSearchWithNonExistingSchema() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        QueryObject queryObject = QueryObject.builder(
                "random-schema",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        try {
            SearchResponse dnpSearchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        } catch (Exception e) {
            // verify metrics
            verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 0, 1);
            verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
            assertTrue(e.getCause() instanceof BadRequestException);
        }
    }

    @Test
    public void testSearchWithNoMatchingQueryString() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);

        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "random query string")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test(expected = ClassCastException.class)
    public void testSearchWithIncorrectQueryStringParam() {
        System.out.println("***** " + name.getMethodName() + " *****");
        QueryObject queryObject = QueryObject.builder(
                "dnpPlayer",
                "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, "incorrect_type")
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        assertEquals(0, searchResponse.getHits().getTotalHits().value);
    }

    /**
     * Tests the search method with a query that contains a QueryStringQuery only.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithQueryStringQuery() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json", "/elasticsearch/data/dnpCity.data.json",
                "/elasticsearch/data/dnpUser3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("MA");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser", "tlqe:dnpCity"})
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                3, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456",
                compartmentPrefix + "tlqe:dnpUser_789",
                compartmentPrefix + "tlqe:dnpCity_12345"));
    }

    /**
     * Tests the search method with a query that contains a nested query only.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithNestedQuery() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json",
                "/elasticsearch/data/dnpUser3.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"test\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                2, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456", compartmentPrefix + "tlqe:dnpUser_789"));
    }

    /**
     * Tests the search method with a nested query containing OR operator.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithNestedQueryWithOROperator() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"test\" OR tlqe\\:dnpUser.phones.phoneNumberType:\"cell\" AND tlqe\\:dnpUser.phones.phoneNumberValue.keyword:\"123-456-0987\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                2, searchResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));
    }

    /**
     * Tests the search method with a nested query with keyword index containing OR operator.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithNestedQueryWithKeywordIndex() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUser.phones.phoneNumberValue.keyword:\"123-456-0987\" AND tlqe\\:dnpUser.phones.phoneNumberType:\"cell\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                2, searchResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));
    }


    /**
     * Tests the search method with a nested query with normalized type containing OR operator.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithNestedQueryWithNormalizedIndex() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUser.phones.phoneNumberValue.normalized:\"123-456-0987\" AND tlqe\\:dnpUser.phones.phoneNumberType:\"cell\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                2, searchResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));
    }

    /**
     * Tests the search method with a nested query containing AND operator.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithNestedQueryWithANDOperator() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"basketball\" AND tlqe\\:dnpUser.phones.phoneNumberType:\"cell\" AND "
                + "tlqe\\:dnpUser.phones.phoneNumberValue.keyword:\"123-456-0987\"");
        query.setQueryStringQuery("tlqe\\:dnpUser.username:\"john\"");
        query.setLogicalOperator(ESLogicalOperatorEnum.AND);
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                1, searchResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));
    }

    /**
     * Tests the search method with a nested query containing both operators, AND & OR.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithNestedQueryWithBothOperator() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"test\" OR tlqe\\:dnpUser.phones.phoneNumberType:\"cell\" " +
                "AND tlqe\\:dnpUser.phones.phoneNumberValue.keyword:\"123-456-0987\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                2, searchResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));

    }

    /**
     * Tests the search method with a nested query containing wrong operators,
     * It's expected to throw a {@link BadRequestException}
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test(expected = BadRequestException.class)
    public void testSearchWithNestedQueryWithWrongOperator() throws Throwable {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"test\" ORR tlqe\\:dnpUser.phones.phoneNumberType:\"cell\" ");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        try{
            SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                    .blockingGet();
        } catch(Exception e){
            deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                    compartmentPrefix + "tlqe:dnpUser_456"));
            throw e.getCause();
        }
    }


    /**
     * Tests the search method with an incorrect format of nested query.
     * It's expected to throw a {@link BadRequestException}
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test(expected = BadRequestException.class)
    public void testSearchWithInvalidNestedQuery() throws Throwable {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        // It should be in "nestedFieldAbsolutePath:"value" logicalOperator nestedFieldAbsolutePath:"value" ..."
        query.setNestedQuery("incorrect format of nested query");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        try{
            defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                    .blockingGet();
        } catch(Exception e){
            deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                    compartmentPrefix + "tlqe:dnpUser_456"));
            throw e.getCause();
        }
    }

    /**
     * Tests the search method with a nested query containing duplicate clauses.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithNestedQueryWithDuplicateClauses() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"test\" OR tlqe\\:dnpUser.hobbies.tag:\"test\" AND " +
                "tlqe\\:dnpUser.phones.phoneNumberType:\"cell\" AND tlqe\\:dnpUser.phones.phoneNumberValue.keyword:\"123-456-0987\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                1, searchResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));
    }

    /**
     * Tests the search method with a query that contains both a QueryStringQuery and a nested query
     * with the OR operator.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithQueryStringQueryAndNestedQueryWithOR() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("john");
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"test\" AND tlqe\\:dnpUser.phones.phoneNumberValue.keyword:\"123-456-0987\"");
        query.setLogicalOperator(ESLogicalOperatorEnum.OR);

        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                2, searchResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));
    }

    /**
     * Tests the search method with a query that contains both a QueryStringQuery and a nested query
     * with the AND operator.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithQueryStringQueryAndNestedQueryWithAND_1() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("john");
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"test\"");
        query.setLogicalOperator(ESLogicalOperatorEnum.AND);

        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                0, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));
    }

    /**
     * Tests the search method with a query that contains both a QueryStringQuery and a nested query
     * with the AND operator.
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithQueryStringQueryAndNestedQueryWithAND_2() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("john");
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.tag:\"basketball\"");
        query.setLogicalOperator(ESLogicalOperatorEnum.AND);

        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                1, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456"));
    }

    /**
     * Tests the search method without query
     *
     * @throws Exception if an error occurs while running the test.
     */
    @Test
    public void testSearchWithoutQuery() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json",
                "/elasticsearch/data/dnpUser3.data.json",
                "/elasticsearch/data/dnpPlayer.data.json"));

        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser", "dnpPlayer"}).build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits",
                4, searchResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456",
                compartmentPrefix + "tlqe:dnpUser_789",
                compartmentPrefix + "tlqe:dnpPlayer_12345"));
    }

    @Test
    public void testSearchNestedDataType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.SEARCH);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.SEARCH);
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json",
                "/elasticsearch/data/dnpUser3.data.json"));

        QueryObject comboQueryObject = QueryObject.builder(
                "tlqe:dnpUser",
                "john",
                Map.of("tlqe:dnpUser.hobbies", "court"))
                .build();
        SearchResponse comboQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, comboQueryObject)
                .blockingGet();
        assertEquals(1, comboQueryResponse.getHits().getTotalHits().value);
        QueryObject singleMatchNestedQueryObject = QueryObject.builder(
                "tlqe:dnpUser",
                Map.of("tlqe:dnpUser.hobbies", "basketball AND court"))
                .build();
        SearchResponse singleMatchNestedQueryResponse = defaultElasticsearchClientRx.search(
                ESIndexTypeEnum.MUTABLE,
                singleMatchNestedQueryObject)
                .blockingGet();
        assertEquals(1, singleMatchNestedQueryResponse.getHits().getTotalHits().value);

        QueryObject multipleMatchesNestedQueryObject = QueryObject.builder(
                "tlqe:dnpUser",
                Map.of("tlqe:dnpUser.hobbies", "court"))
                .build();
        SearchResponse multipleMatchesNestedQueryResponse = defaultElasticsearchClientRx.search(
                ESIndexTypeEnum.MUTABLE,
                multipleMatchesNestedQueryObject)
                .blockingGet();
        assertEquals(3, multipleMatchesNestedQueryResponse.getHits().getTotalHits().value);

        QueryObject multilevelMatchesNestedQueryObject = QueryObject.builder(
                "tlqe:dnpUser",
                Map.of("tlqe:dnpUser.hobbies.organization", "NBA OR NCAA"))
                .build();
        SearchResponse multilevelMatchesNestedQueryResponse = defaultElasticsearchClientRx.search(
                ESIndexTypeEnum.MUTABLE,
                multilevelMatchesNestedQueryObject)
                .blockingGet();
        assertEquals(1, multilevelMatchesNestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456",
                compartmentPrefix + "tlqe:dnpUser_789"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.SEARCH, previousCounterValues, previousTimerValues, 4, 0);
    }

    @Test
    public void testGet() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.GET);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.GET);

        loadData(defaultElasticsearchClientRx, defaultData);
        MultiGetResponse getResponse = defaultElasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "dnpPlayer_00002", compartmentPrefix + "dnpPlayer_00003"))
                .blockingGet();
        Assert.assertEquals(1, getResponse.getResponses()[0].getResponse().getSourceAsMap().get("schemaVersion"));
        Assert.assertTrue(getResponse.getResponses()[0].getResponse().isExists());
        Assert.assertTrue(getResponse.getResponses()[1].getResponse().isExists());
        Assert.assertEquals(2, getResponse.getResponses().length);
        var sourceAsString = getResponse.getResponses()[0].getResponse().getSourceAsString();
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.OWNER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CONTEXTUAL_OWNER_ID));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.TIEBREAKER_ID));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.DATASPACE));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.APP_NAME));
        Assert.assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATION_DATE_TIME));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATED_BY_USER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATED_BY_AGENT_ID));
        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.GET, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetNonExistingDocument() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.GET);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.GET);

        MultiGetResponse getResponse = defaultElasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "dnpPlayerDummy_1", compartmentPrefix + "dnpPlayerDummy_2"))
                .blockingGet();
        Assert.assertEquals(0, getResponse.getResponses().length);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.GET, previousCounterValues, previousTimerValues, 1, 0);

    }

    @Test
    public void testGetWithIncorrectKeyFormat() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        Try<MultiGetResponse> getResponse = Try.of(() -> defaultElasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of("dnpPlayerDummy1", "dnpPlayerDummy2"))
                .blockingGet());
        assertException(getResponse, BadRequestException.class, "Key needs to be in the format of <ownerId>_<appName>_<dataspace>_<schemaId>_<id>");
    }

    @Test
    public void testDeleteWithIncorrectKeyFormat() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.DELETE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.DELETE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        Try<BulkResponse> deleteResponse = Try.of(() -> defaultElasticsearchClientRx
                .delete(ESIndexTypeEnum.MUTABLE, List.of("dnpPlayerDummy1", "dnpPlayerDummy2"))
                .blockingGet());
        assertException(deleteResponse, BadRequestException.class, "Key needs to be in the format of <ownerId>_<appName>_<dataspace>_<schemaId>_<id>");

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.DELETE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testDelete() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.DELETE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.DELETE);

        loadData(defaultElasticsearchClientRx, defaultData);
        BulkResponse deleteResponse = deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00001"));
        Assert.assertEquals("DELETE", deleteResponse.getItems()[0].getOpType().name());
        deleteData(defaultElasticsearchClientRx, defaultKeys);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.DELETE, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testDeleteWithUnauthorizedPartnerMembership() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.DELETE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.DELETE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        testActionWithUnauthorizedPartnerMembership(ActionType.DELETE);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.DELETE, previousCounterValues, previousTimerValues, 1, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testGetWithUnauthorizedPartnerMembership() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.GET);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.GET);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        testActionWithUnauthorizedPartnerMembership(ActionType.GET);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.GET, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testUpdateWithUnauthorizedPartnerMembership() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        testActionWithUnauthorizedPartnerMembership(ActionType.UPDATE);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    public void testActionWithUnauthorizedPartnerMembership(ActionType actionType) throws Exception {

        String partnerNetworkNodeId = "unauthorizedPartnerNetworkNodeId1";
        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName, partnerNetworkNodeId, defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, null);

        loadData(defaultElasticsearchClientRx, defaultData);

        Try<Void> action = Try.run(() -> {
            switch (actionType) {
                case DELETE:
                    elasticsearchClientRx.delete(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "dnpPlayer_00001")).blockingGet();
                    break;
                case GET:
                    elasticsearchClientRx.get(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "dnpPlayer_00001")).blockingGet();
                    break;
                case UPDATE:
                    String payloadToBeUpdated = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer1.data.json");
                    List<String> updatePayload = Arrays.asList(payloadToBeUpdated);
                    elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, updatePayload).blockingGet();
                    break;
            }
        });
        assertException(action, AccessDeniedException.class, "User doesn't have permission for doc");
        deleteData(defaultElasticsearchClientRx, defaultKeys);
    }

    @Test
    public void testDeleteWithUnauthorizedProcessNetworkId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.DELETE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.DELETE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        testActionWithUnauthorizedProcessNetworkId(ActionType.DELETE);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.DELETE, previousCounterValues, previousTimerValues, 1, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testGetWithUnauthorizedProcessNetworkId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.GET);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.GET);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        testActionWithUnauthorizedProcessNetworkId(ActionType.GET);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.GET, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testUpdateWithUnauthorizedProcessNetworkId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        testActionWithUnauthorizedProcessNetworkId(ActionType.UPDATE);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    public void testActionWithUnauthorizedProcessNetworkId(ActionType actionType) throws Exception {

        // Set to defaultProcessNetworkId
        String processNetworkId1 = "processNetworkId1";
        String processNetworkId2 = "processNetworkId2";

        WvAccessControls wvAccessControlsMock1 = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId1, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );
        WvAccessControls wvAccessControlsMock2 = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId2, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );
        ElasticsearchClientRx processNetworkId1ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock1,
                processNetworkId1);

        ElasticsearchClientRx processNetworkId2ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock2,
                processNetworkId2);

        loadData(processNetworkId1ElasticsearchClientRx,
                List.of("/elasticsearch/data/dnpHike2.data.json"));

        Try<Void> action = Try.run(() -> {
            switch (actionType) {
                case DELETE:
                    processNetworkId2ElasticsearchClientRx.delete(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "tlqe:dnpHike_456")).blockingGet();
                    break;
                case GET:
                    processNetworkId2ElasticsearchClientRx.get(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "tlqe:dnpHike_456")).blockingGet();
                    break;
                case UPDATE:
                    String payloadToBeUpdated = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2.data.json");
                    List<String> updatePayload = Arrays.asList(payloadToBeUpdated);
                    processNetworkId2ElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, updatePayload).blockingGet();
                    break;
            }
        });
        assertException(action, AccessDeniedException.class, "User doesn't have permission for doc");
        deleteData(processNetworkId1ElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpHike_456"));
    }

    @Test
    public void testUpdateProcessNetworkIdWhenEmpty() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);

        // create data with no processNetworkId
        loadData(accessControlDisabledElasticsearchClientRx, List.of("/elasticsearch/data/dnpHike1.data.json"));

        Try<Void> action = Try.run(() -> {
            elasticsearchClientRxWithNoProcessNetwork.get(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "tlqe:dnpHike_123")).blockingGet();
        });
        // access data whose schema contains processNetworkId when there is no processNetworkId in the header failed
        assertException(action, AccessDeniedException.class, "User doesn't have permission for doc");

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, defaultProcessNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );
        // switching to a client whose processNetworkId is set
        ElasticsearchClientRx processNetworkId1ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                defaultProcessNetworkId);

        String dnpHikeData = ResourceUtils.loadResource("/elasticsearch/data/dnpHike1.data.json");
        List<String> payload = List.of(dnpHikeData);

        // update the processNetworkId so it can be accessed
        Single<BulkResponse> response = processNetworkId1ElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE,
                payload);
        assertEquals(200, response.blockingGet().status().getStatus());

        // assert that the data is accessible and the processNetworkId is set
        MultiGetResponse afterUpdateGetResponse = processNetworkId1ElasticsearchClientRx.get(
                ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "tlqe:dnpHike_123")).blockingGet();
        assertEquals(true, afterUpdateGetResponse.getResponses()[0].getResponse().isExists());
        Map<String, String> dataMap = (Map<String, String>) afterUpdateGetResponse.getResponses()[0].getResponse()
                .getSourceAsMap().get("tlqe:dnpHike");
        assertEquals(dataMap.get(BaseWorldviewClient.PROCESS_NETWORK_ID), defaultProcessNetworkId);
        deleteData(processNetworkId1ElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpHike_123"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 1, 0);

    }

    @Test
    public void testAppOwnerUpdatePartnerNetworkNodeIdWhenEmptyAllowed() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        testUpdatePartnerNetworkNodeIdWhenEmpty(WorldviewClientTestUtil
                .mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testAppOwnerUpdatePartnerNetworkNodeIdWhenEmptyNotAllowed() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        testUpdatePartnerNetworkNodeIdWhenEmpty(WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName,
                defaultPartnerNetworkNodeId, null));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 1, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 2);
    }

    public void testUpdatePartnerNetworkNodeIdWhenEmpty(TLAuthzTokenClient tlAuthzTokenClient) throws Exception {
        // create document with payload that has no partnerNetworkNodeId
        loadData(accessControlDisabledElasticsearchClientRx, List.of("/elasticsearch/data/dnpPlayer1.missing_partnerNetworkNodeId.data.json"));

        WvAccessControls wvAccessControls = WvAccessControls.create(
                tlAuthzTokenClient,
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx updateElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace, defaultOwnerId, wvAccessControls, null);

        Try<MultiGetResponse> getAction = Try.of(() -> updateElasticsearchClientRx.get(
                ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "dnpPlayer_00001")).blockingGet());

        var membershipNetworkNodeIds = tlAuthzTokenClient.getMembershipNetworkNodeId(defaultOwnerId,
                defaultAppName);
        if (AccessControlHelper.isOwner(defaultOwnerId, membershipNetworkNodeIds)) {
            assertTrue(getAction.get().getResponses()[0].getResponse().isExists());
            loadData(updateElasticsearchClientRx, List.of("/elasticsearch/data/dnpPlayer1.data.json"));

        } else {
            // assert that the data is NOT accessible by the partner
            assertException(getAction, AccessDeniedException.class, "User doesn't have permission for doc");

            // update the document with as a partner should throw AccessDeniedException
            Try<Void> updateAction = Try.run(() -> loadData(updateElasticsearchClientRx,
                    List.of("/elasticsearch/data/dnpPlayer1.data.json")));

            assertException(updateAction, AccessDeniedException.class, "User doesn't have permission for doc");
        }

        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00001"));

    }

    @Test
    public void testDeleteNonExistingDocument() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.DELETE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.DELETE);

        BulkResponse deleteReponse = deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "random_id"));
        Assert.assertEquals(RestStatus.NOT_FOUND, deleteReponse.getItems()[0].status());

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.DELETE, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testIndexDocument() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        // Step #1: Index documents
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> indexResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());
        assertEquals(compartmentPrefix + "tlqe:dnpUser_123",
                indexResponse.blockingGet().getItems()[0].getResponse().getId());
        Thread.sleep(1000);

        // Step #2: Get documents count
        Request countRequest = new Request("GET",
                BaseElasticsearchClient
                        .getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                                ElasticsearchActionType.READ) + "/_count");
        Response countResponse = restHighLevelClient.getLowLevelClient().performRequest(countRequest);

        // Step #3: Get dnpUser document through ES API to check if the access control related fields are populated
        var docId = compartmentPrefix + "tlqe:dnpUser_123";
        Request getRequest = new Request("GET",
                BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                        ElasticsearchActionType.READ) + "/_doc/" + docId);
        Response getResponse = restHighLevelClient.getLowLevelClient().performRequest(getRequest);
        JsonObject source = JsonObject.fromJson(EntityUtils.toString(getResponse.getEntity())).get()
                .getJsonObject("_source");
        assertEquals(defaultOwnerId, source.getString(BaseWorldviewClient.OWNER_ID));
        assertEquals(docId, source.getString(BaseWorldviewClient.TIEBREAKER_ID));
        assertEquals(defaultContextualOwnerId, source.getString(BaseWorldviewClient.CONTEXTUAL_OWNER_ID));
        assertEquals(defaultDataspace, source.getString(BaseWorldviewClient.DATASPACE));
        assertEquals(defaultAppName, source.getString(BaseWorldviewClient.APP_NAME));
        printPrettyJson(EntityUtils.toString(getResponse.getEntity()));

        // Step #4: Search dnpUser documents
        QueryObject dnpUserQueryObject = QueryObject.builder(
                "tlqe:dnpUser",
                "john")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        SearchResponse dnpUserSearchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, dnpUserQueryObject).blockingGet();
        assertEquals(1, dnpUserSearchResponse.getHits().getTotalHits().value);
        String sourceAsString = dnpUserSearchResponse.getHits().getAt(0).getSourceAsString();
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.OWNER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.OWNER_ID).equals(defaultOwnerId));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CONTEXTUAL_OWNER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CONTEXTUAL_OWNER_ID).equals(defaultContextualOwnerId));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.TIEBREAKER_ID));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.DATASPACE));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.APP_NAME));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATION_DATE_TIME));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATED_BY_USER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATED_BY_AGENT_ID));
        printPrettyJson(sourceAsString);

        // Step #5: Search documents with invalid schema param
        QueryObject dnpQueryObject = QueryObject.builder(
                "dnp",
                "pulpit")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();
        try {
            SearchResponse dnpSearchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, dnpQueryObject).blockingGet();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof BadRequestException);
        }
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testIndexDocumentWithNoMapping() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpNoMapping.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> indexResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        boolean thrown = false;
        try {
            indexResponse.blockingGet();
        } catch (Exception e1) {
            thrown = true;
            if (e1.getCause() instanceof SchemaValidationException) {
                assertTrue(e1.getCause().getMessage().contains("The ES Mapping for the object you are attempting to index is incorrectly set or none of store attributes are set to true"));
            }
        }
        assertTrue(thrown);

    }

    @Test
    public void testDuplicateKeyExceptionDuringRolloverLazyFix() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.spy(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        BDDMockito.given(SchemasRepo.getInstance(nullable(Vertx.class), any()))
                .willReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsWithSchemaInfo(defaultAppName)).thenReturn(List.of(
                        Triple.of("tlqe:dnpUser", 1,
                                ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json")))
        );

        String alias = "write_once_write";
        String docId = compartmentPrefix + "tlqe:dnpUser_123";
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE,
                true, container.getHttpHostAddress(), Pair.of(true, false));

        // Step1: get current write index before rollover
        GetAliasesRequest getAliasesRequestBefore = new GetAliasesRequest(alias);
        GetAliasesResponse getAliasesResponseBefore = restHighLevelClient.indices().getAlias(getAliasesRequestBefore, RequestOptions.DEFAULT);
        String oldIndexName = getAliasesResponseBefore.getAliases().keySet().stream().findFirst()
                .orElseThrow(() -> new RuntimeException("No index found for alias: " + alias));

        // Step2: R1 create document using client not sdk method
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> indexResponseOld = defaultElasticsearchClientRx.index(ESIndexTypeEnum.WRITE_ONCE, indexPayload);

        GetMappingsRequest getMappingsRequestWriteOnce = new GetMappingsRequest().indices(BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE));
        GetMappingsResponse getMappingsResponseWriteOnce = restHighLevelClient.indices().getMapping(getMappingsRequestWriteOnce, RequestOptions.DEFAULT);
        assertEquals(1, getMappingsResponseWriteOnce.mappings().size());
        var mapping = getMappingsResponseWriteOnce.mappings().values().stream().findFirst();
        Map<String, Object> mappingSource = mapping.get().getSourceAsMap();

        assertEquals(200, indexResponseOld.blockingGet().status().getStatus());
        assertEquals(oldIndexName, indexResponseOld.blockingGet().getItems()[0].getIndex());

        // Step3: Perform rollover using RolloverRequest
        RolloverRequest rolloverRequest = new RolloverRequest(alias, null);
        RolloverResponse rolloverResponse = restHighLevelClient.indices()
                .rollover(rolloverRequest, RequestOptions.DEFAULT);

        assertTrue("Rollover should succeed", rolloverResponse.isRolledOver());
        String newIndexName = rolloverResponse.getNewIndex();
        Assert.assertNotEquals("New index should be different from old index", oldIndexName, newIndexName);

        // Step4: Update read alias to include new index
        IndicesAliasesRequest aliasRequest = new IndicesAliasesRequest();
        IndicesAliasesRequest.AliasActions addAction = new IndicesAliasesRequest
                .AliasActions(IndicesAliasesRequest.AliasActions.Type.ADD)
                .index(newIndexName)
                .alias(BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.WRITE_ONCE,
                        ElasticsearchActionType.READ));
        aliasRequest.addAliasAction(addAction);
        AcknowledgedResponse ackResponse = restHighLevelClient.indices().updateAliases(aliasRequest, RequestOptions.DEFAULT);
        assertTrue("Update aliases should succeed", ackResponse.isAcknowledged());

        // Step5: Update read alias to exclude old index
        IndicesAliasesRequest.AliasActions removeAction = new IndicesAliasesRequest
                .AliasActions(IndicesAliasesRequest.AliasActions.Type.REMOVE)
                .index(oldIndexName)
                .alias(BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.WRITE_ONCE,
                        ElasticsearchActionType.READ));
        aliasRequest.addAliasAction(removeAction);
        restHighLevelClient.indices().updateAliases(aliasRequest, RequestOptions.DEFAULT);
        AcknowledgedResponse ackResponse2 = restHighLevelClient.indices().updateAliases(aliasRequest, RequestOptions.DEFAULT);
        assertTrue("Update aliases should succeed", ackResponse2.isAcknowledged());

        // Step6: R2 create same docid on new index using sdk method
        String dnpUserData2 = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.update.data.json");
        List<String> indexPayload2 = List.of(dnpUserData2);
        Single<BulkResponse> indexResponseNew = defaultElasticsearchClientRx.index(ESIndexTypeEnum.WRITE_ONCE, indexPayload2);
        assertEquals(200, indexResponseNew.blockingGet().status().getStatus());
        assertEquals(newIndexName, indexResponseNew.blockingGet().getItems()[0].getIndex());

        // Step7: Update alias to again include old index
        IndicesAliasesRequest.AliasActions addActions = new IndicesAliasesRequest
                .AliasActions(IndicesAliasesRequest.AliasActions.Type.ADD)
                .index(oldIndexName)
                .alias(BaseElasticsearchClient.getIndexAliasByTypeAndAction(ESIndexTypeEnum.WRITE_ONCE,
                        ElasticsearchActionType.READ));
        aliasRequest.addAliasAction(addActions);
        restHighLevelClient.indices().updateAliases(aliasRequest, RequestOptions.DEFAULT);
        AcknowledgedResponse ackResponse3 = restHighLevelClient.indices().updateAliases(aliasRequest, RequestOptions.DEFAULT);
        assertTrue("Update aliases should succeed", ackResponse3.isAcknowledged());

        // Step8: get the newer document using get
        Single<MultiGetResponse> getResponse = defaultElasticsearchClientRx.get(ESIndexTypeEnum.WRITE_ONCE, List.of(docId));
        assertFalse("Get request should return success", getResponse.blockingGet().getResponses()[0].isFailed());
        Map<String, Object> sourceMap = getResponse.blockingGet().getResponses()[0].getResponse().getSourceAsMap();
        Map<String, Object> userData = (Map<String, Object>) sourceMap.get("tlqe:dnpUser");
        Map<String, String> userAddress = (Map<String, String>) userData.get("address");
        assertEquals("Cambridge", userAddress.get("city"));

        // Step9: R3 update using sdk method
        Map<String, Object> userData2Map = Json.IMPL.getMapper().readValue(dnpUserData2, Map.class);
        Map<String, Object> dnpUserMap = (Map<String, Object>) userData2Map.get("tlqe:dnpUser");
        Map<String, String> dnpUserCityMap = (Map<String, String>) dnpUserMap.get("address");
        dnpUserCityMap.put("city", dnpUserCityMap.get("city") + "_updated");
        String modifiedDnpUserData2 = Json.IMPL.getMapper().writeValueAsString(userData2Map);
        List<String> updatePayload = List.of(modifiedDnpUserData2);
        Single<BulkResponse> updateResponse =
                defaultElasticsearchClientRx.update(ESIndexTypeEnum.WRITE_ONCE, updatePayload);

        assertEquals(200, updateResponse.blockingGet().status().getStatus());

        String updatedIndexName = updateResponse.blockingGet().getItems()[0].getIndex();
        assertEquals("Update should target the new index", newIndexName, updatedIndexName);

        // Step10: verify if correct document is returned
        Single<MultiGetResponse> getResponse2 = defaultElasticsearchClientRx.get(ESIndexTypeEnum.WRITE_ONCE, List.of(docId));
        assertFalse("Get request should return success", getResponse2.blockingGet().getResponses()[0].isFailed());
        Map<String, Object> sourceMap2 = getResponse2.blockingGet().getResponses()[0].getResponse().getSourceAsMap();
        Map<String, Object> userData2 = (Map<String, Object>) sourceMap2.get("tlqe:dnpUser");
        Map<String, String> userAddress2 = (Map<String, String>) userData2.get("address");
        assertEquals("Cambridge_updated", userAddress2.get("city"));

        DeleteRequest deleteOld = new DeleteRequest(oldIndexName, docId);
        restHighLevelClient.delete(deleteOld, RequestOptions.DEFAULT);

        DeleteRequest deleteNew = new DeleteRequest(newIndexName, docId);
        restHighLevelClient.delete(deleteNew, RequestOptions.DEFAULT);
    }
    @Test
    public void testIndexDocumentWithNoSchema() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpNoSchema.data.json");
        List<String> payload = List.of(dnpUserData);

        Try<Void> indexOperation = Try.run(() -> {
            BulkResponse indexResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload).blockingGet();
        });

        assertException(indexOperation, Exception.class, "ClientSchemaManager: invalid input: schema is null");

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testIndexDocumentWithMissingId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        // Step #1: Index documents
        var indexResponse = loadData(defaultElasticsearchClientRx,
                List.of("/elasticsearch/data/dnpUser1.missing_id.data.json"));
        String docId = indexResponse.getItems()[0].getResponse().getId();

        Request getRequest = new Request("GET",
                BaseElasticsearchClient
                        .getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE,
                                ElasticsearchActionType.READ) + "/_doc/" + docId);
        Response getResponse = restHighLevelClient.getLowLevelClient().performRequest(getRequest);
        JsonObject dnpUser = JsonObject.fromJson(EntityUtils.toString(getResponse.getEntity())).get();
        assertEquals(docId, dnpUser.getString("_id"));
        deleteData(defaultElasticsearchClientRx, List.of(docId));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testIndexDocumentWithNoProcessNetworkMembershipShouldFail() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        WvAccessControls wvAccessControlsMock1 = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName, defaultPartnerNetworkNodeId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx process1ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace, defaultOwnerId, wvAccessControlsMock1, defaultProcessNetworkId);

        var createOperation = Try.of(() -> loadData(process1ElasticsearchClientRx,
                List.of("/elasticsearch/data/dnpHike1.data.json")));

        assertException(createOperation, AccessDeniedException.class, "User doesn't have permission for doc");

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testUpdateExistingDocumentWithIndex() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        testUpdateDocument(DocWriteRequest.OpType.INDEX);

    }

    /**
     * Verifies that an update request for a non-existent document fails with a NotFoundException.
     * Ensures that the operation does not proceed and no update metrics are recorded.
     */
    @Test
    public void testUpdateFailsWhenDocumentIsMissing() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.check(
                                eq(TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_UPDATE),
                                anyBoolean(), (DnpContextRx) any()))
                .thenReturn(true);

        // Perform deleting operation
        defaultElasticsearchClientRx.delete(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "tlqe:dnpUser_123"))
                .blockingGet();

        // Step: Attempt update with non-existent document ID
        String nonExistingDoc = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> updatePayload = List.of(nonExistingDoc);

        defaultElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, updatePayload)
                .test()
                .assertError(throwable -> {
                    assertTrue(throwable instanceof NotFoundException);
                    assertTrue(throwable.getMessage().contains("update operation cannot proceed"));
                    return true;
                });
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));

    }

    /**
     * Verifies that a create request for an already existing document fails with a BadRequestException.
     * Confirms the operation is blocked and no additional metrics are recorded for the failed attempt.
     */
    @Test
    public void testCreateFailsWhenDocumentAlreadyExists() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.check(
                                eq(TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_CREATE),
                                anyBoolean(), (DnpContextRx) any()))
                .thenReturn(true);

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> indexResponse = defaultElasticsearchClientRx.create(ESIndexTypeEnum.MUTABLE, indexPayload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());

        defaultElasticsearchClientRx.create(ESIndexTypeEnum.MUTABLE, indexPayload)
                .test()
                .assertError(throwable -> {
                    assertTrue(throwable instanceof BadRequestException);
                    assertTrue(throwable.getMessage().contains("create operation cannot proceed"));
                    return true;
                });
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));
    }


    @Test
    public void testCreateAnExistingDocumentShouldReturnConflict() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.CREATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.CREATE);

        // Step #1: Index documents
        String fileLocation = "/elasticsearch/data/dnpUser1.data.json";
        List<String> payload = List.of(ResourceUtils.loadResource(fileLocation));
        loadData(defaultElasticsearchClientRx, List.of(fileLocation));

        Single<BulkResponse> createResponse = defaultElasticsearchClientRx.create(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, createResponse.blockingGet().status().getStatus());
        assertEquals(RestStatus.CONFLICT, createResponse.blockingGet().getItems()[0].getFailure().getStatus());

        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.CREATE, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testIndexWithOlderSchemaVersion() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        indexOrUpdateWithAndOlderSchemaVersion(DocWriteRequest.OpType.INDEX);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 1, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testUpdateWithOlderSchemaVersion() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        indexOrUpdateWithAndOlderSchemaVersion(DocWriteRequest.OpType.UPDATE);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testUpdateChangeImmutablePartnerNetworkNodeId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpPlayer1.data.json"));

        String updateFile = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer1.partnerNetworkNodeId2.data.json");
        List<String> updatePayload = List.of(updateFile);

        Try<BulkResponse> updateOperation = Try.of(() -> defaultElasticsearchClientRx
                .update(ESIndexTypeEnum.MUTABLE, updatePayload)
                .blockingGet());

        assertException(updateOperation, BadRequestException.class,
                BaseWorldviewClient.PARTNER_NETWORK_NODE_ID + " is immutable field and the value of this field has been set");
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00001"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testUpdateChangeMutablePartnerNetworkNodeIds() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpPlayer1_withMultiplePartners.data.json"));

        String updateFile = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer1_withMultiplePartners3.data.json");
        List<String> updatePayload = List.of(updateFile);

        defaultElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, updatePayload)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_withMultiplePartners_00001"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testUpdateChangeImmutableProcessNetworkId() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);
        var previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        String processNetworkId2 = "processNetworkId2";

        WvAccessControls wvAccessControlsMock1 = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, defaultProcessNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );
        WvAccessControls wvAccessControlsMock2 = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId2, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx processNetworkId1ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock1,
                defaultProcessNetworkId);

        ElasticsearchClientRx processNetworkId2ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock2,
                processNetworkId2);

        loadData(processNetworkId1ElasticsearchClientRx, List.of("/elasticsearch/data/dnpHike1.data.json"));

        String updateFile = ResourceUtils.loadResource("/elasticsearch/data/dnpHike1.data.json");
        List<String> updatePayload = List.of(updateFile);

        Try<BulkResponse> updateOperation = Try.of(() -> processNetworkId2ElasticsearchClientRx
                .update(ESIndexTypeEnum.MUTABLE, updatePayload)
                .blockingGet());

        assertException(updateOperation, AccessDeniedException.class, "User doesn't have permission for doc");
        deleteData(processNetworkId1ElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpHike_123"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }


    @Test
    public void testUpdateLinkingOnAsPartner() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);

        testUpdateAsPartner(true);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testUpdateLinkingOffAsPartner() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);

        testUpdateAsPartner(false);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 1, 0);
    }

    public void testUpdateAsPartner(boolean isLinkingOn) throws Exception {

        WvAccessControls partner1WvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(defaultOwnerId, defaultAppName, defaultPartnerNetworkNodeId, defaultProcessNetworkId),
                isLinkingOn,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRx partner1ElasticsearchClientRx = createElasticsearchClient(defaultAppName,
                defaultDataspace, defaultOwnerId, partner1WvAccessControls, null);

        String fileLocation = "/elasticsearch/data/dnpPlayer1.data.json";
        String payloadToBeUpdated = ResourceUtils.loadResource(fileLocation);

        loadData(partner1ElasticsearchClientRx, List.of(fileLocation));

        List<String> updatePayload = Collections.singletonList(payloadToBeUpdated);

        BulkResponse updateResponse = partner1ElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE,
                updatePayload).blockingGet();
        assertEquals(200, updateResponse.status().getStatus());

        deleteData(partner1ElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00001"));
    }

    private void indexOrUpdateWithAndOlderSchemaVersion(DocWriteRequest.OpType opType) {

        String payloadDnpPlayer4 = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion2.data.json");
        List<String> payload = Collections.singletonList(payloadDnpPlayer4);

        Single<BulkResponse> response = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, response.blockingGet().status().getStatus());


        Try<Void> updateOperation = Try.run(() -> {
            // Upload doc with an older schemaVersion
            String payloadDnpPlayer4Old = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion1.data.json");
            List<String> payloadOld = Collections.singletonList(payloadDnpPlayer4Old);
            if (opType == DocWriteRequest.OpType.INDEX) {
                defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payloadOld).blockingGet();
            } else {
                defaultElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payloadOld).blockingGet();
            }
        });
        assertException(updateOperation, BadRequestException.class, "Invalid schemaVersion=1");
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00004"));
    }

    @Test
    public void testIndexWithNewerSchemaVersion() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        indexOrUpdateWithNewerSchemaVersion(DocWriteRequest.OpType.INDEX);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testUpdateWithNewerSchemaVersion() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);

        indexOrUpdateWithNewerSchemaVersion(DocWriteRequest.OpType.UPDATE);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 1, 0);
    }

    private void indexOrUpdateWithNewerSchemaVersion(DocWriteRequest.OpType opType) throws WvClientException {
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00004"));

        String payloadDnpPlayer4 = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion1.data.json");
        List<String> payload = Collections.singletonList(payloadDnpPlayer4);

        Single<BulkResponse> response = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, response.blockingGet().status().getStatus());

        // Upload doc with a newer schemaVersion
        String payloadDnpPlayer4New = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion2.data.json");
        List<String> payloadNew = Collections.singletonList(payloadDnpPlayer4New);
        Single<BulkResponse> newResponse;
        if (opType == DocWriteRequest.OpType.INDEX) {
            newResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payloadNew);
        } else {
            newResponse = defaultElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payloadNew);
        }
        assertEquals(200, newResponse.blockingGet().status().getStatus());
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "dnpPlayer_00004"));
    }

    @Test
    public void testUpdateWithMissingId() throws WvClientException {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);
        long previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.missing_id.data.json");
        List<String> payload = List.of(dnpUserData);

        Try<BulkResponse> updateOperation = Try.of(() -> defaultElasticsearchClientRx
                .update(ESIndexTypeEnum.MUTABLE, payload)
                .blockingGet());

        assertException(updateOperation, NoSuchFieldException.class, "field id not found, required for elasticsearch update operation");

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 1);
    }

    @Test
    public void testUpdateExistingDocument() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);

        testUpdateDocument(DocWriteRequest.OpType.UPDATE);
    }

    @Test
    public void testUpdateShouldReturnOpTypeUpdate() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.UPDATE);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.UPDATE);

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> payload = List.of(dnpUserData);

        Single<BulkResponse> updateResponse = defaultElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, payload);
        assertEquals(200, updateResponse.blockingGet().status().getStatus());
        assertEquals("UPDATE", updateResponse.blockingGet().getItems()[0].getOpType().name());
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.UPDATE, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testDeleteByApp() throws Exception {

        String appName = "deleteByApp";
        String dataspace = "deleteByApp";

        WvAccessControls ownerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, appName, defaultProcessNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRx = createElasticsearchClient(appName,
                dataspace,
                defaultOwnerId,
                ownerWvAccessControlsMock,
                defaultProcessNetworkId
        );

        loadData(elasticsearchClientRx, List.of("/elasticsearch/data/dnpHike1.data.json",
                "/elasticsearch/data/dnpHike2.data.json"));

        compartmentPrefix = defaultOwnerId + "_" + appName + "_" + dataspace + "_";
        MultiGetResponse getResponse = elasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE,
                        List.of(compartmentPrefix + "tlqe:dnpHike_123", compartmentPrefix + "tlqe:dnpHike_456")).blockingGet();
        Assert.assertEquals(2, getResponse.getResponses().length);
        Arrays.stream(getResponse.getResponses())
                .filter(resp -> resp.getId().equals("tlqe:dnpHike_123"))
                .forEach(existedDoc -> Assert.assertTrue(existedDoc.getResponse().isExists()));
        Arrays.stream(getResponse.getResponses())
                .filter(resp -> resp.getId().equals("tlqe:dnpHike_456"))
                .forEach(existedDoc -> Assert.assertTrue(existedDoc.getResponse().isExists()));

        QueryObject queryObject = QueryObject.builder(
                "tlqe:dnpHike", "appName:deleteByApp").build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        Assert.assertEquals(2, searchResponse.getHits().getTotalHits().value);

        BulkByScrollResponse deleteResponse = elasticsearchClientRx.deleteByApp(ESIndexTypeEnum.MUTABLE).blockingGet();
        Assert.assertEquals(2, deleteResponse.getDeleted());
    }

    @Test
    public void testDeleteByDataspace() throws Exception {

        String appName = "deleteByDataspace";
        String dataspace = "deleteByDataspace";

        WvAccessControls ownerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, appName, defaultProcessNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        ElasticsearchClientRxImpl elasticsearchClientRx = createElasticsearchClient(appName,
                dataspace,
                defaultOwnerId,
                ownerWvAccessControlsMock,
                defaultProcessNetworkId
        );

        loadData(elasticsearchClientRx, List.of("/elasticsearch/data/dnpHike1.data.json",
                "/elasticsearch/data/dnpHike2.data.json"));

        compartmentPrefix = defaultOwnerId + "_" + appName + "_" + dataspace + "_";
        MultiGetResponse getResponse = elasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "tlqe:dnpHike_123", compartmentPrefix + "tlqe:dnpHike_456")).blockingGet();
        Assert.assertEquals(2, getResponse.getResponses().length);
        Arrays.stream(getResponse.getResponses())
                .filter(resp -> resp.getId().equals("tlqe:dnpHike_123"))
                .forEach(existedDoc -> Assert.assertTrue(existedDoc.getResponse().isExists()));
        Arrays.stream(getResponse.getResponses())
                .filter(resp -> resp.getId().equals("tlqe:dnpHike_456"))
                .forEach(existedDoc -> Assert.assertTrue(existedDoc.getResponse().isExists()));

        QueryObject queryObject = QueryObject.builder(
                "tlqe:dnpHike", "dataspace:deleteByDataspace").build();
        SearchResponse searchResponse = elasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();
        Assert.assertEquals(2, searchResponse.getHits().getTotalHits().value);

        BulkByScrollResponse deleteResponse = elasticsearchClientRx.deleteByDataspace(ESIndexTypeEnum.MUTABLE).blockingGet();
        Assert.assertEquals(2, deleteResponse.getDeleted());
    }

    /**
     * To test the type ahead query on single non nested field
     *
     * @throws Exception
     */
    @Test
    public void testTypeAheadQueryOnNonNestedField() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json",
                "/elasticsearch/data/dnpUser3.data.json"));

        //To create an object of type ahead query
        TypeAheadQuery typeAheadQuery = new TypeAheadQuery();
        typeAheadQuery.setQuery("sc");
        typeAheadQuery.setFields("tlqe:dnpUser.college");

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "")
                .withTypeAheadQuery(typeAheadQuery)
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(3, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456",
                compartmentPrefix + "tlqe:dnpUser_789"));

    }

    /**
     * To test the type ahead query on single nested field
     *
     * @throws Exception
     */
    //@Ignore("Ignore for now, somehow using typeAhead not able to find doc if run together with other tests. It works fine by itself")
    @Test
    public void testTypeAheadQueryOnSingleNestedField() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.spy(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        BDDMockito.given(SchemasRepo.getInstance(nullable(Vertx.class), any()))
                .willReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsForApp(any(String.class))).thenReturn(defaultDataEsMappings);

        loadData(elasticsearchClientRxWithNoProcessNetwork, List.of("/elasticsearch/data/dnpUser3.data.json"));

        //To create an object of type ahead query
        TypeAheadQuery typeAheadQuery = new TypeAheadQuery();
        typeAheadQuery.setQuery("ice");
        typeAheadQuery.setFields("tlqe:dnpUser.hobbies.tag");

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "tlqe\\:dnpUser.username:\"testUserName\"")
                .withTypeAheadQuery(typeAheadQuery)
                .build();

        SearchResponse nestedQueryResponse = elasticsearchClientRxWithNoProcessNetwork.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();

        assertEquals(1, nestedQueryResponse.getHits().getHits().length);
        deleteData(elasticsearchClientRxWithNoProcessNetwork, List.of(compartmentPrefix + "tlqe:dnpUser_789"));

    }

    /**
     * To test the type ahead query on multiple nested field belong to different nested paths
     *
     * @throws Exception
     */
    //@Ignore("Ignore for now, somehow using typeAhead not able to find doc if run together with other tests. It works fine by itself")
    @Test
    public void testTypeAheadQueryOnMultipleNestedField() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.spy(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        BDDMockito.given(SchemasRepo.getInstance(nullable(Vertx.class), any()))
                .willReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsForApp(any(String.class))).thenReturn(defaultDataEsMappings);

        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        //To create an object of type ahead query
        TypeAheadQuery typeAheadQuery = new TypeAheadQuery();
        typeAheadQuery.setQuery("tes");
        typeAheadQuery.setFields("tlqe:dnpUser.hobbies.tag", "tlqe:dnpUser.phones.phoneNumberType");

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "")
                .withTypeAheadQuery(typeAheadQuery)
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(2, nestedQueryResponse.getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123", compartmentPrefix + "tlqe:dnpUser_456"));

    }

    /**
     * To test the type ahead query in combination with queryStringQuery & nested query
     *
     * @throws Exception
     */
    @Test
    public void testTypeAheadQueryWithQueryStringQueryAndNestedQuery() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json"));

        //To create an object of type ahead query
        TypeAheadQuery typeAheadQuery = new TypeAheadQuery();
        typeAheadQuery.setQuery("sc");
        typeAheadQuery.setFields("tlqe:dnpUser.college");

        Query query =  new Query();
        query.setNestedQuery("tlqe\\:dnpUser.hobbies.location: \"court\"");
        query.setQueryStringQuery("john");
        query.setLogicalOperator(ESLogicalOperatorEnum.AND);

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser")
                .withQuery(query)
                .withTypeAheadQuery(typeAheadQuery)
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(1, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123", compartmentPrefix + "tlqe:dnpUser_456"));
    }

    @Test
    public void testDeleteWithMPF() throws Exception {
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.check(eq(TL_4717_OPENSEARCH_BATCH_PROCESSING), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);
        PowerMockito.doReturn(Map.of("dummyPayload1", "index1", "dummyPayload2", "index2"))
                .when((BaseElasticsearchClient) defaultElasticsearchClientRx, "validateKeysAndAccessControl",
                        restHighLevelClient, ESIndexTypeEnum.MUTABLE, List.of("dummyPayload1", "dummyPayload2"));
        var transportClientRxMock = mock(TransportClientRx.class);
        when(dnpContextRx.transport()).thenReturn(transportClientRxMock);
        var messageClientRxMock =  mock(MessageClientRx.class);
        when(transportClientRxMock.messages()).thenReturn(messageClientRxMock);
        when(messageClientRxMock.publishFact(anyString(), any(OpensearchManagerOpensearchBulkRequestV2.class),
                any(MessageOptions.class))).thenReturn(Completable.complete());

        defaultElasticsearchClientRx.delete(ESIndexTypeEnum.MUTABLE, List.of("dummyPayload1", "dummyPayload2"))
                .test()
                .awaitDone(2, TimeUnit.SECONDS)
                .assertValue(response -> !response.hasFailures())
                .assertValue(response -> response.getItems().length == 2)
                .assertValue(response -> response.getItems()[0].getId().equals("dummyPayload1"))
                .assertValue(response -> response.getItems()[0].getOpType() == org.elasticsearch.action.DocWriteRequest.OpType.DELETE);

        verify(messageClientRxMock, times(2)).publishFact(anyString(), any(OpensearchManagerOpensearchBulkRequestV2.class), any(MessageOptions.class));
    }

    @Test
    public void testSendBulkRequest() {
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.check(eq(TL_4717_OPENSEARCH_BATCH_PROCESSING), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);

        var transportClientRxMock = mock(TransportClientRx.class);
        when(dnpContextRx.transport()).thenReturn(transportClientRxMock);
        var messageClientRxMock =  mock(MessageClientRx.class);
        when(transportClientRxMock.messages()).thenReturn(messageClientRxMock);
        when(messageClientRxMock.publishFact(anyString(), any(OpensearchManagerOpensearchBulkRequestV2.class), any(MessageOptions.class))).thenReturn(Completable.complete());

        var opType = DocWriteRequest.OpType.INDEX;

        var opensearchPayloads = new ArrayList<OpensearchPayload>();
        BulkRequest request = new BulkRequest();

        var docMap = new HashMap<>();
        docMap.put(BaseWorldviewClient.APP_NAME, "testAppName");
        docMap.put(BaseWorldviewClient.TIEBREAKER_ID, "dummyDocId");
        String targetIndex = "dummyIndex";

        DocWriteRequest<?> req = new IndexRequest(targetIndex).source(docMap, XContentType.JSON)
                .id("dummyDocId")
                .opType(opType);

        OpensearchPayload opensearchPayload1;
        OpensearchPayload opensearchPayload2;
        try {
            opensearchPayload1 = new OpensearchPayload()
                    .withDocId("dummyDocId")
                    .withPayload(Json.IMPL.getMapper().writeValueAsString(docMap))
                    .withTargetIndex(targetIndex)
                    .withOperationType(opType.name());
            opensearchPayload2 = new OpensearchPayload()
                    .withDocId("dummyDocId")
                    .withPayload(Json.IMPL.getMapper().writeValueAsString(docMap))
                    .withTargetIndex(targetIndex)
                    .withOperationType(opType.name());

        } catch (JsonProcessingException e) {
            throw new InternalException("Invalid JSON format for ES Document in request", e);
        }
        request.add(req);
        opensearchPayloads.add(opensearchPayload1);
        opensearchPayloads.add(opensearchPayload2);
        defaultElasticsearchClientRx.sendBulkRequests(request, opensearchPayloads, opType)
                .test()
                .awaitDone(2, TimeUnit.SECONDS)
                .assertValue(response -> !response.hasFailures())
                .assertValue(response -> response.getItems().length == 2)
                .assertValue(response -> response.getItems()[0].getId().equals("dummyDocId"))
                .assertValue(response -> response.getItems()[0].getOpType() == DocWriteRequest.OpType.INDEX);
        verify(messageClientRxMock, times(2)).publishFact(anyString(), any(OpensearchManagerOpensearchBulkRequestV2.class), any(MessageOptions.class));
    }

    @Test
    public void testCalculateCurrentStateFromBaseState() {
        var currentStateExists = true;

        var dataSection = new HashMap<String, String>();

        Map<String, Object> docMap = new HashMap<>();
        docMap.put("currentBaseState", "BaseState1");
        docMap.put("currentSubState", "");
        docMap.put(SCHEMA_ID, "someSchemaId");
        docMap.put("someSchemaId", dataSection);

        var elasticsearchValidationResult = new ElasticsearchValidationResult(
                null, null, null,
                0, null, Collections.emptySet(),
                false, currentStateExists, null, null);

        defaultElasticsearchClientRx.populateCurrentState(elasticsearchValidationResult, docMap);
        Assert.assertEquals("BaseState1", ((Map<String, String>) docMap.get(docMap.get(SCHEMA_ID))).get("currentState"));
    }

    @Test
    public void testCalculateCurrentStateFromSubState() {
        var currentStateExists = true;

        var dataSection = new HashMap<String, String>();

        Map<String, Object> docMap = new HashMap<>();
        docMap.put("currentBaseState", "BaseState2");
        docMap.put("currentSubState", "SubStateA");
        docMap.put(SCHEMA_ID, "someSchemaId");
        docMap.put("someSchemaId", dataSection);

        var elasticsearchValidationResult = new ElasticsearchValidationResult(
                null, null, null,
                0, null, Collections.emptySet(),
                false, currentStateExists, null, null);

        defaultElasticsearchClientRx.populateCurrentState(elasticsearchValidationResult, docMap);
        Assert.assertEquals("SubStateA", ((Map<String, String>) docMap.get(docMap.get(SCHEMA_ID))).get("currentState"));
    }

    @Test
    public void testCalculateCurrentStateNonWorkflowObject() {
        var currentStateExists = true;

        var dataSection = new HashMap<String, String>();
        dataSection.put("currentState", "NonWorkflowState");

        Map<String, Object> docMap = new HashMap<>();
        docMap.put("currentBaseState", "");
        docMap.put("currentSubState", "");
        docMap.put(SCHEMA_ID, "someSchemaId");
        docMap.put("someSchemaId", dataSection);

        var elasticsearchValidationResult = new ElasticsearchValidationResult(
                null, null, null,
                0, null, Collections.emptySet(),
                false, currentStateExists, null, null);

        defaultElasticsearchClientRx.populateCurrentState(elasticsearchValidationResult, docMap);
        Assert.assertEquals("NonWorkflowState", ((Map<String, String>) docMap.get(docMap.get(SCHEMA_ID))).get("currentState"));
    }

    @Test
    public void testCalculateCurrentStateWithWorkflowObjectWithNoState() {
        var currentStateExists = true;

        var dataSection = new HashMap<String, String>();

        Map<String, Object> docMap = new HashMap<>();
        docMap.put("currentBaseState", "");
        docMap.put("currentSubState", "");
        docMap.put(SCHEMA_ID, "someSchemaId");
        docMap.put("someSchemaId", dataSection);

        var elasticsearchValidationResult = new ElasticsearchValidationResult(
                null, null, null,
                0, null, Collections.emptySet(),
                false, currentStateExists, null, null);

        defaultElasticsearchClientRx.populateCurrentState(elasticsearchValidationResult, docMap);
        Assert.assertNull(((Map<String, String>) docMap.get(docMap.get(SCHEMA_ID))).get("currentState"));
    }

    /**
     * Tests the various Elasticsearch operations' response action.
     *
     * This test method covers indexing, updating, deleting, creating, and updating
     * operations on Elasticsearch data.
     *
     * @throws Exception If there's an exception during the test.
     */
    @Test
    public void testOpenSearchMPFBatchResponseAction() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // To mock static check method of FeatureToggleClient class
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.check(eq(TL_4717_OPENSEARCH_BATCH_PROCESSING), any(Boolean.class), any(DnpContextRx.class)))
                .thenReturn(true);

        // To mock the publishFact on MessageClientRx
        when(dnpContextRx.transport()).thenReturn(mock(TransportClientRx.class));
        when(dnpContextRx.transport().messages()).thenReturn(mock(MessageClientRx.class));
        when(dnpContextRx.transport().messages().publishFact(anyString(), any(OpensearchManagerOpensearchBulkRequestV2.class),
                any(MessageOptions.class))).thenReturn(Completable.complete());

        // Perform indexing operation
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> indexAsCreateResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, indexPayload);
        BulkResponse bulkResponse = indexAsCreateResponse.blockingGet();
        assertTrue(bulkResponse.getItems()[0].getResponse().getResult() == DocWriteResponse.Result.CREATED);

        // Perform updating operation through index api
        // Please note that in this case, it will still return action as created. With OS-manager implementation,
        // this response is dummy now. The sole exception is for update operation
        // since it will throw an exception since the index and create operations are dummies
        // WV team will revisit this in future if needed.
        String dnpUserUpdateData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.update.data.json");
        List<String> updatePayload = List.of(dnpUserUpdateData);
        Single<BulkResponse> indexAsUpdateResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, updatePayload);
        bulkResponse = indexAsUpdateResponse.blockingGet();
        assertTrue(bulkResponse.getItems()[0].getResponse().getResult() == DocWriteResponse.Result.CREATED);

        // Perform deleting operation
        Single<BulkResponse> DeleteResponse = defaultElasticsearchClientRx.delete(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "tlqe:dnpUser_123"));
        bulkResponse = DeleteResponse.blockingGet();
        assertTrue(bulkResponse.getItems()[0].getResponse().getResult() == DocWriteResponse.Result.DELETED);

        // Perform creating operation
        Single<BulkResponse> createResponse = defaultElasticsearchClientRx.create(ESIndexTypeEnum.MUTABLE, indexPayload);
        bulkResponse = createResponse.blockingGet();
        assertTrue(bulkResponse.getItems()[0].getResponse().getResult() == DocWriteResponse.Result.CREATED);

        // Perform updating operation
        try {
            Single<BulkResponse> updateResponse = defaultElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, updatePayload);
            bulkResponse = updateResponse.blockingGet();
            assertTrue(bulkResponse.getItems()[0].getResponse().getResult() == DocWriteResponse.Result.UPDATED);
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof  NotFoundException);
            assertTrue(e.getCause().getMessage().contains("update operation cannot proceed"));

        }
    }

    /**
     * Tests the index operation with token expiry and fallback.
     *
     * @throws Exception If there's an exception during the test.
     */
    @Test
    public void testIndexOpTokenExpiryWithFallback() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        ElasticsearchClientRx elasticsearchClientRx = createSpyElasticsearchClient( defaultAppName, defaultDataspace,
                defaultOwnerId);

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, indexPayload);
        BulkResponse bulkResponse = response.blockingGet();

        // Assert
        Assert.assertNotNull(bulkResponse);
        assertFalse(bulkResponse.hasFailures());

        // Cleaning up test doc
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));
    }

    /**
     * Tests the create operation with token expiry and fallback.
     *
     * @throws Exception If there's an exception during the test.
     */
    @Test
    public void testCreateOpTokenExpiryWithFallback() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Ensure we clean up the doc before creation, otherwise we'll run into CONFLICT exception
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));

        ElasticsearchClientRx elasticsearchClientRx = createSpyElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId);

        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> response = elasticsearchClientRx.create(ESIndexTypeEnum.MUTABLE, indexPayload);
        BulkResponse bulkResponse = response.blockingGet();

        // Assert
        Assert.assertNotNull(bulkResponse);
        assertFalse(bulkResponse.hasFailures());

        // Cleaning up test doc
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));
    }

    /**
     * Tests the update operation with token expiry and fallback.
     *
     * @throws Exception If there's an exception during the test.
     */
    @Test
    public void testUpdateOpTokenExpiryWithFallback() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");


        // Step #1: Index document
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> indexResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, indexPayload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());

        // Step #2: Update document
        String dnpUserUpdateData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.update.data.json");
        List<String> updatePayload = List.of(dnpUserUpdateData);

        Single<BulkResponse> updateResponse;

        ElasticsearchClientRx elasticsearchClientRx = createSpyElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId);
        updateResponse = elasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, updatePayload);

        // Assert
        assertEquals(200, updateResponse.blockingGet().status().getStatus());
        assertEquals(RestStatus.OK, updateResponse.blockingGet().getItems()[0].status());

        // Cleaning up test doc
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));
    }

    /**
     * Tests the delete operation with token expiry and fallback.
     *
     * @throws Exception If there's an exception during the test.
     */
    @Test
    public void testDeleteOpTokenExpiryWithFallback() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Step #1: Index document
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> indexResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, indexPayload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());

        // Step #2: Delete document
        ElasticsearchClientRx elasticsearchClientRx = createSpyElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId);
        deleteData(elasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));

    }

    /**
     * Tests the search operation with token expiry and fallback.
     *
     * @throws Exception If there's an exception during the test.
     */
    @Test
    public void testSearchOpTokenExpiryWithFallback() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Step #1: Load documents
        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                false,
                Sets.newHashSet(),
                contextLogger
        );
        ElasticsearchClientRx elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, null);
        loadData(elasticsearchClientRx, defaultData);

        // Step #2: Search documents
        QueryObject queryObject = QueryObject.builder(
                        "dnpPlayer",
                        "Hewitt OR Somerville")
                .addQueryStringParams(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true)
                .build();

        ElasticsearchClientRx elasticsearchClientRxSpy = createSpyElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId);
        SearchResponse searchResponse = elasticsearchClientRxSpy.search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet();

        // Assert
        assertEquals(2, searchResponse.getHits().getTotalHits().value);

        // Cleaning up test doc
        deleteData(elasticsearchClientRx, defaultKeys);

    }

    /**
     * Tests the get operation with token expiry and fallback.
     *
     * @throws Exception If there's an exception during the test.
     */
    @Test
    public void testGetOpTokenExpiryWithFallback() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Step #1: Load documents
        loadData(defaultElasticsearchClientRx, defaultData);

        // Step #1: Get documents
        ElasticsearchClientRx elasticsearchClientRxSpy = createSpyElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId);
        MultiGetResponse getResponse = elasticsearchClientRxSpy
                .get(ESIndexTypeEnum.MUTABLE, List.of(compartmentPrefix + "dnpPlayer_00002", compartmentPrefix + "dnpPlayer_00003"))
                .blockingGet();

        // Assert
        Assert.assertEquals(1, getResponse.getResponses()[0].getResponse().getSourceAsMap().get("schemaVersion"));
        Assert.assertTrue(getResponse.getResponses()[0].getResponse().isExists());
        Assert.assertTrue(getResponse.getResponses()[1].getResponse().isExists());
        Assert.assertEquals(2, getResponse.getResponses().length);

        // Cleaning up test doc
        deleteData(defaultElasticsearchClientRx, defaultKeys);
    }

    private BulkResponse deleteData(ElasticsearchClientRx elasticsearchClientRx, List<String> keys) {
        return elasticsearchClientRx.delete(ESIndexTypeEnum.MUTABLE, keys).blockingGet();
    }

    private void testUpdateDocument(DocWriteRequest.OpType opType) throws Exception {

        // Step #1: Index document
        String dnpUserData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        List<String> indexPayload = List.of(dnpUserData);
        Single<BulkResponse> indexResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, indexPayload);
        assertEquals(200, indexResponse.blockingGet().status().getStatus());

        // Step #2: Check document before update
        Request beforeUpdateGetRequest = new Request("GET",
                BaseElasticsearchClient
                        .getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE, ElasticsearchActionType.READ)
                        + "/_doc/" + compartmentPrefix + "tlqe:dnpUser_123");
        Response beforeUpdateGetResponse = restHighLevelClient
                .getLowLevelClient()
                .performRequest(beforeUpdateGetRequest);
        JsonObject beforeUpdateDnpUser = JsonObject.fromJson(
                EntityUtils.toString(beforeUpdateGetResponse.getEntity())).get();
        assertNotNull(
                beforeUpdateDnpUser
                        .getJsonObject("_source")
                        .getString(BaseWorldviewClient.CREATION_DATE_TIME));
        assertNotNull(
                beforeUpdateDnpUser
                        .getJsonObject("_source")
                        .getString(BaseWorldviewClient.CREATED_BY_USER_ID));
        assertNotNull(
                beforeUpdateDnpUser
                        .getJsonObject("_source")
                        .getString(BaseWorldviewClient.CREATED_BY_AGENT_ID));
        assertEquals("Boston",
                beforeUpdateDnpUser
                        .getJsonObject("_source")
                        .getJsonObject("tlqe:dnpUser")
                        .getJsonObject("address")
                        .getString("city"));

        // Step #3: Update document
        String dnpUserUpdateData = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.update.data.json");
        List<String> updatePayload = List.of(dnpUserUpdateData);

        Single<BulkResponse> updateResponse;
        if (opType == DocWriteRequest.OpType.INDEX) {
            updateResponse = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, updatePayload);
        } else {
            updateResponse = defaultElasticsearchClientRx.update(ESIndexTypeEnum.MUTABLE, updatePayload);
        }
        assertEquals(200, updateResponse.blockingGet().status().getStatus());

        // Step #2: Check document after update
        Request afterUpdateGetRequest = new Request("GET",
                BaseElasticsearchClient
                        .getIndexAliasByTypeAndAction(ESIndexTypeEnum.MUTABLE, ElasticsearchActionType.READ)
                        + "/_doc/" + compartmentPrefix + "tlqe:dnpUser_123");
        Response afterUpdateGetResponse = restHighLevelClient
                .getLowLevelClient()
                .performRequest(afterUpdateGetRequest);
        JsonObject afterUpdateDnpUser = JsonObject.fromJson(
                EntityUtils.toString(afterUpdateGetResponse.getEntity())).get();
        if( opType == DocWriteRequest.OpType.UPDATE ) {
            assertNotNull(
                    afterUpdateDnpUser
                            .getJsonObject("_source")
                            .getString(BaseWorldviewClient.LAST_UPDATED_DATE_TIME));
            assertNotNull(
                    afterUpdateDnpUser
                            .getJsonObject("_source")
                            .getString(BaseWorldviewClient.LAST_UPDATED_BY_USER_ID));
            assertNotNull(
                    afterUpdateDnpUser
                            .getJsonObject("_source")
                            .getString(BaseWorldviewClient.LAST_UPDATED_BY_AGENT_ID));
            assertEquals("Cambridge",
                    afterUpdateDnpUser
                            .getJsonObject("_source")
                            .getJsonObject("tlqe:dnpUser")
                            .getJsonObject("address")
                            .getString("city"));
        }
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123"));

    }

    private void printPrettyJson(String inputJson) {
        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        JsonParser jp = new JsonParser();
        JsonElement je = jp.parse(inputJson);
        String prettyJsonString = gson.toJson(je);

        System.out.println(prettyJsonString);
    }

    private BulkResponse loadData(ElasticsearchClientRx elasticsearchClientRx,
                                  List<String> data) throws Exception {
        List<String> payloads = data.stream().map(payload -> ResourceUtils.loadResource(payload))
                .collect(Collectors.toList());

        BulkResponse response = elasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, payloads).blockingGet();
        assertEquals(200, response.status().getStatus());
        assertEquals(false, response.hasFailures());

        RefreshRequest refreshRequest = new RefreshRequest(BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE));
        restHighLevelClient.indices().refresh(refreshRequest, RequestOptions.DEFAULT);

        return response;
    }

    public void assertException(Try<?> action, Class<? extends Throwable> exceptionType, String errorMessage) {
        boolean thrown = false;
        try {
            action.get();
        } catch (Exception e1) {
            thrown = true;
            if (e1.getCause().getCause() instanceof BadRequestException) {
                try {
                    ((ElasticsearchValidationException) e1.getCause().getCause().getCause())
                            .getFailedItems().get(0).getResult().get();
                } catch (Exception e2) {
                    assertEquals(exceptionType, e2.getCause().getClass());
                    assertTrue(e2.getCause().getMessage().contains(errorMessage));
                }

            }
        }
        assertTrue("Failed to assert that an exception is thrown", thrown);
    }

    public void assertExceptionForSubType(Try<?> action, Class<? extends Throwable> exceptionType, String errorMessage) {
        boolean thrown = false;
        try {
            action.get();
        } catch (Exception e1) {
            thrown = true;
            if (e1.getCause().getCause() instanceof BadRequestException) {
                    assertEquals(exceptionType, (e1.getCause().getCause()).getClass());
                    assertTrue(e1.getCause().getMessage().contains(errorMessage));
            }
        }
        assertTrue(thrown);
    }

    private static ElasticsearchClientRxImpl createElasticsearchClient(String appName,
                                                                       String dataspace,
                                                                       String ownerId,
                                                                       WvAccessControls wvAccessControls,
                                                                       String processNetworkId) throws Exception {

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        if (processNetworkId != null) {
            Mockito.when(eventHeaders.processNetworkId()).thenReturn(processNetworkId);
        } else {
            Mockito.when(eventHeaders.processNetworkId()).thenReturn(null);
        }

        TestUtils.setupMicrometerMetrics();

        when(elasticsearchClientRxFactory.getElasticsearchClient()).thenReturn(restHighLevelClient);

        when(elasticsearchClientRxFactory.getElasticsearchClient(anyBoolean())).thenReturn(restHighLevelClient);

        ElasticsearchClientRxImpl elasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                vdbClientSchemaManager,
                wvAccessControls,
                restHighLevelClient,
                worldviewMetricRegistryMock,
                redisClientMock,
                dnpContextRx,
                elasticsearchClientRxFactory));

        mockCustomizationFromRedis(elasticsearchClientRx, clientSchemaManager);

        return elasticsearchClientRx;
    }

    /**
     * Creates a spy instance of the ElasticsearchClientRxImpl for testing purposes.
     * It mocks exceptions that simulate token expiration in Elasticsearch operations.
     *
//     * @param restHighLevelClientRxSpy spy for the RestHighLevelClient.
     * @param appName                  application name.
     * @param dataspace                dataspace.
     * @param ownerId                  owner ID.
     * @return A spy instance of ElasticsearchClientRxImpl.
     * @throws Exception If there's an exception during setup.
     */
    private static ElasticsearchClientRxImpl createSpyElasticsearchClient(String appName,
                                                                          String dataspace,
                                                                          String ownerId) throws Exception {
        // To mock EventHeaders
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(null);

        TestUtils.setupMicrometerMetrics();

        // To mock Token expiry exception for Elasticsearch operations -rxBulkAsync, rxMgetAsync, rxSearchAsync for first call only.
        var responseException = PowerMockito.mock(ResponseException.class);
        PowerMockito.when(responseException.getMessage()).thenReturn("The security token included in the request is expired");

        // Created membership with null processNetworkId, so exception will be thrown
        WvAccessControls wvAccessControls = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                false,
                Sets.newHashSet(),
                contextLogger
        );

        when(elasticsearchClientRxFactory.getElasticsearchClient()).thenReturn(restHighLevelClient);

        when(elasticsearchClientRxFactory.getElasticsearchClient(anyBoolean())).thenReturn(restHighLevelClient);

        ElasticsearchClientRxImpl elasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                null,
                wvAccessControls,
                restHighLevelClient,
                worldviewMetricRegistryMock,
                redisClientMock,
                dnpContextRx,
                elasticsearchClientRxFactory));

        mockCustomizationFromRedis(elasticsearchClientRx, clientSchemaManager);

        return elasticsearchClientRx;
    }

    @Test
    public void testIndexCityDataNoSubTypeInExistingDocAndUpdateRequest() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        int num_to_index = 1;
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpCity.data.json"));

        String updateDoc = ResourceUtils.loadResource("/elasticsearch/data/dnpCity.data.json");
        Single<BulkResponse> response = defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, List.of(updateDoc));
        BulkResponse bulkResponse = response.blockingGet();

        Assert.assertNotNull(bulkResponse);
        assertFalse(bulkResponse.hasFailures());
        Assert.assertEquals(bulkResponse.getItems().length, num_to_index);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpCity_12345"));
    }

    @Test
    public void testIndexCityDataSubTypePresentInExistingDocAndNotInPayload() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpCity.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpCityWithSubType.data.json"));

        String updateDoc = ResourceUtils.loadResource("/elasticsearch/data/dnpCity.data.json");
        JsonNode updateUserData = Json.decodeValue(updateDoc, JsonNode.class).get();

        Try<BulkResponse> indexAction = Try.of(() -> defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, List.of(updateDoc))
                .blockingGet());

        assertException(indexAction, InternalException.class, "Invalid subtype: " + updateUserData.get("subType") + " must be same as previous. For doc Id: " + updateUserData.get("id"));
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpCity_12345"));
    }

    @Test
    public void testIndexCityDataInvalidSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpCity.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpCityWithSubType.data.json"));

        String updateDoc = ResourceUtils.loadResource("/elasticsearch/data/dnpCityWithSubType2.data.json");
        JsonNode updateUserData = Json.decodeValue(updateDoc, JsonNode.class).get();

        Try<BulkResponse> indexAction = Try.of(() -> defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, List.of(updateDoc))
                .blockingGet());

        assertException(indexAction, InternalException.class, "Invalid subtype: " + updateUserData.get("subType") + " must be same as previous. For doc Id: " + updateUserData.get("id"));
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpCity_12345"));
    }

    @Test
    public void testIndexCityDataWithSubTypeAsEmptySpaces() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpCity.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpCityWithSubType.data.json"));

        String updateDoc = ResourceUtils.loadResource("/elasticsearch/data/dnpCityWithEmptySpacesAsSubType.data.json");
        JsonNode updateUserData = Json.decodeValue(updateDoc, JsonNode.class).get();


        Try<BulkResponse> indexAction = Try.of(() -> defaultElasticsearchClientRx.index(ESIndexTypeEnum.MUTABLE, List.of(updateDoc))
                .blockingGet());

        assertException(indexAction, InternalException.class, "Invalid subtype: " + updateUserData.get("subType") + " must be same as previous. For doc Id: " + updateUserData.get("id"));
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpCity_12345"));
    }

    @Test
    public void testSearchWithValidSingleSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom_1");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert

        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithNullOrValidSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubTypeNull.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"
                ));

        Query query = new Query();
        query.setQueryStringQuery("(subType:null OR subType:ext_custom) AND (tlqe\\:dnpUser.username:pulpit OR tlqe\\:dnpUser.username:pulpit_1)");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert

        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithMultiValidSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json", "/elasticsearch/data/dnpUserSubType.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom OR subType:ext_custom_1");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);

    }

    @Test
    public void testSearchWithMultiNullSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json", "/elasticsearch/data/dnpUserSubTypeNull.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(subType:null OR subType:null) AND tlqe\\:dnpUser.username:\"pulpit_1\"");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() -> defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(1, searchResponse.get().getHits().getHits().length);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithSubTypeInClause() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:(null,null)");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertExceptionForSubType(searchResponse, BadRequestException.class, "This format of querying is not currently supported for subType. The correct usage would be - subType: ext_testSubtype");
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithQueryWithMultiSubTypeWithCustomAttr() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom_1 AND tlqe\\:dnpUser.ext_CustAttr:\"cust\" AND tlqe\\:dnpUser.address.state:MA");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);

    }

    @Test
    public void testSearchMatchingAllFieldsInsideDataNodeWithWildcard() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("tlqe\\:dnpUser.\\*:\"cust\"");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);

    }

    @Test
    public void testSearchWildcardAgainstKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("tlqe\\:dnpUser.address.country.keyword:*en_US*");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Ignore("This will be fixed when wildcard related code is fixed")
    public void testSearchWildcardAgainstText() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("tlqe\\:dnpUser.address.country:*en_US*");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchRegexpQueryAgainstKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("tlqe\\:dnpUser.email:/.*@test\\.(com|org)/");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchExistQueryAgainstKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("_exists_:tlqe\\:dnpUser.email");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchNotExistQueryAgainstKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("!_exists_:tlqe\\:dnpUser.email");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(0, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchNotOperatorQuery() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json",
                "/elasticsearch/data/dnpUserSubType_3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("tlqe\\:dnpUser.high-school:* AND NOT tlqe\\:dnpUser.high-school:cust");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchPrefixOperatorQuery() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json",
                "/elasticsearch/data/dnpUserSubType_3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("-subType:ext_custom_1 +tlqe\\:dnpUser.high-school:cust");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testComplexSearchWithPrefixAndExplicitOperator() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json",
                "/elasticsearch/data/dnpUserSubType_3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(+tlqe\\:dnpUser.high-school:school1 "
                + "AND (tlqe\\:dnpUser.address.city:Boston^2 OR tlqe\\:dnpUser.address.city:Pittsburgh)) "
                + "AND NOT tlqe\\:dnpUser.address.country:en_US");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }


    @Test
    public void testSearchWithQueryStringQueryWithValidSubTypeAndCustAttr() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType.data.json"));

        String queryStringQuery = "subType:ext_custom_1 AND tlqe\\:dnpUser.ext_CustAttr:cust";
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser", queryStringQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert

        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);

    }

    @Test
    public void testSearchWithQueryStringQueryWithNonExistentSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json",
                "/elasticsearch/data/dnpUserSubType_1.data.json"));

        String queryStringQuery = "tlqe\\:dnpUser.ext_CustAttr:\"cust\"";
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser", queryStringQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithKeywordWithNonExistentSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json",
                "/elasticsearch/data/dnpUserSubType_1.data.json"));

        String queryStringQuery = "tlqe\\:dnpUser.ext_CustAttrKeyword:\"fickle\"";
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser", queryStringQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithQueryStringQueryWithNullOrValidSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubTypeNull.data.json", "/elasticsearch/data/dnpUserSubType_2.data.json"));

        String queryStringQuery = "subType:null OR subType:ext_custom";
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser", queryStringQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(2, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);

    }

    @Test
    public void testSearchWithQueryStringQueryWithNullSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubTypeNull.data.json",
                "/elasticsearch/data/dnpUserSubType.data.json", "/elasticsearch/data/dnpUserSubType_1.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:null");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert

        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithQueryStringQueryWithNullSubTypeInCaps() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubTypeNull.data.json","/elasticsearch/data/dnpUserSubType.data.json",
                "/elasticsearch/data/dnpUserSubType_1.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:NULL");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert

        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithQueryStringQueryWithEmptySubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubTypeNull.data.json","/elasticsearch/data/dnpUserSubTypeEmpty.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:\"\"");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() ->defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert

        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithValidMultiSubTypeAndCustomField() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" ,
                "/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(subType:ext_custom_1 OR subType:ext_custom) AND tlqe\\:dnpUser.username:pulpit");
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(3, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testGetWithSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        String result = ResourceUtils.loadResource("/elasticsearch/data/dnpUserSubType_2.data.json");
        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.GET);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.GET);
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        loadData(defaultElasticsearchClientRx, defaultSubTypeData);
        MultiGetResponse getResponse = defaultElasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of("00000000-0000-0000-0000-000000000000_datamesh-pipeline-manager_default_tlqe:dnpUser_45623423424245"))
                .blockingGet();
        Assert.assertEquals(1, getResponse.getResponses()[0].getResponse().getSourceAsMap().get("schemaVersion"));
        Assert.assertTrue(getResponse.getResponses()[0].getResponse().isExists());
        Assert.assertEquals(1, getResponse.getResponses().length);

        var sourceAsString = getResponse.getResponses()[0].getResponse().getSourceAsString();
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.OWNER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CONTEXTUAL_OWNER_ID));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.TIEBREAKER_ID));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.DATASPACE));
        assertNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.APP_NAME));
        Assert.assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATION_DATE_TIME));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.SUBTYPE));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATED_BY_USER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString).get().getString(BaseWorldviewClient.CREATED_BY_AGENT_ID));
        Map<String, Object> map = JsonObject.fromJson(sourceAsString).get().getMap();
        map.remove(BaseWorldviewClient.CREATION_DATE_TIME);
        // Compare only the data inside the data section since there are some systems field getting added by WV layer
        assertEquals(JsonObject.fromJson(result).get().getMap().get("tlqe:dnpUser"), map.get("tlqe:dnpUser"));
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.GET, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetWithSubTypeWithMultipleKeys() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        String result1 = ResourceUtils.loadResource("/elasticsearch/data/dnpUserSubType_2.data.json");
        String result2 = ResourceUtils.loadResource("/elasticsearch/data/dnpUserSubType_1.data.json");

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.GET);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.GET);
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        loadData(defaultElasticsearchClientRx, defaultMultiSubTypeData);
        MultiGetResponse getResponse = defaultElasticsearchClientRx
                .get(ESIndexTypeEnum.MUTABLE, List.of(
                        "00000000-0000-0000-0000-000000000000_datamesh-pipeline-manager_default_tlqe:dnpUser_45623423424245",
                        "00000000-0000-0000-0000-000000000000_datamesh-pipeline-manager_default_tlqe:dnpUser_34"))
                .blockingGet();
        Assert.assertEquals(1, getResponse.getResponses()[0].getResponse().getSourceAsMap().get("schemaVersion"));
        Assert.assertTrue(getResponse.getResponses()[0].getResponse().isExists());
        Assert.assertEquals(1, getResponse.getResponses()[1].getResponse().getSourceAsMap().get("schemaVersion"));
        Assert.assertTrue(getResponse.getResponses()[1].getResponse().isExists());
        Assert.assertEquals(2, getResponse.getResponses().length);

        var sourceAsString1 = getResponse.getResponses()[0].getResponse().getSourceAsString();
        var sourceAsString2 = getResponse.getResponses()[1].getResponse().getSourceAsString();

        assertNotNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.OWNER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.CONTEXTUAL_OWNER_ID));
        assertNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.TIEBREAKER_ID));
        assertNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.DATASPACE));
        assertNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.APP_NAME));
        Assert.assertNotNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.CREATION_DATE_TIME));
        assertNotNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.CREATED_BY_USER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.CREATED_BY_AGENT_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString1).get().getString(BaseWorldviewClient.SUBTYPE));

        Map<String, Object> map1 = JsonObject.fromJson(sourceAsString1).get().getMap();
        map1.remove(BaseWorldviewClient.CREATION_DATE_TIME);
        // Compare only the data inside the data section since there are some systems field getting added by WV layer
        assertEquals(JsonObject.fromJson(result1).get().getMap().get("tlqe:dnpUser"), map1.get("tlqe:dnpUser"));

        assertNotNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.OWNER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.CONTEXTUAL_OWNER_ID));
        assertNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.TIEBREAKER_ID));
        assertNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.DATASPACE));
        assertNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.APP_NAME));
        Assert.assertNotNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.CREATION_DATE_TIME));
        assertNotNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.CREATED_BY_USER_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.CREATED_BY_AGENT_ID));
        assertNotNull(JsonObject.fromJson(sourceAsString2).get().getString(BaseWorldviewClient.SUBTYPE));

        Map<String, Object> map2 = JsonObject.fromJson(sourceAsString2).get().getMap();
        map2.remove(BaseWorldviewClient.CREATION_DATE_TIME);

        var diffResult = Maps.difference((Map) JsonObject.fromJson(result2).get().getMap().get("tlqe:dnpUser"), (Map) map2.get("tlqe:dnpUser"));
        var diff = diffResult.entriesDiffering();
        assertEquals(JsonObject.fromJson(result2).get().getMap().get("tlqe:dnpUser"), map2.get("tlqe:dnpUser"));

        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.GET, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testSearchWithNestedQueryWithSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom");
        query.setNestedQuery("tlqe\\:dnpUserWithNestedType.phones.ext_Phone:\"phone\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }

    @Test
    public void testSearchWithNestedQueryWithOROperatorWithSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json", "/elasticsearch/data/dnpUserSubType_Nested1.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUserWithNestedType.phones.ext_Phone:\"phone\" OR tlqe\\:dnpUserWithNestedType.ext_membershipDetails.ext_membershipType:\"type2\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }

    @Test
    public void testSearchWithNestedQueryWithANDOperatorWithSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json", "/elasticsearch/data/dnpUserSubType_Nested1.data.json"));

        Query query = new Query();
        query.setNestedQuery("tlqe\\:dnpUserWithNestedType.phones.ext_Phone:\"phone\" AND tlqe\\:dnpUserWithNestedType.ext_membershipDetails.ext_membershipType:\"type1\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }

    @Test
    public void testSearchWithNestedQueriesWithSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json", "/elasticsearch/data/dnpUserSubType_Nested1.data.json"));

        Map<String, String> nestedQueries = new HashMap<>();
        nestedQueries.put("tlqe:dnpUserWithNestedType.ext_membershipDetails","tlqe\\:dnpUserWithNestedType.ext_membershipDetails.ext_membershipType:\"type2\"");

        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType",  nestedQueries)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }


    @Test
    public void testSearchWithNestedQueryWithValidSubTypeValueInQSQ() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.doCallRealMethod().when(SchemasRepo.class, "removeTopLevelFields", anyString());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom");
        query.setNestedQuery("tlqe\\:dnpUserWithNestedType.phones.ext_Phone:\"phone\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }

    @Test
    public void testSearchWithNestedQueryWithOROperatorWithValidMultipleSubTypeValueInQSQ() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json", "/elasticsearch/data/dnpUserSubType_Nested1.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom OR subType:ext_custom_1");
        query.setNestedQuery("tlqe\\:dnpUserWithNestedType.phones.ext_Phone:\"phone\" OR tlqe\\:dnpUserWithNestedType.ext_membershipDetails.ext_membershipType:\"type2\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }

    @Test
    public void testSearchWithNestedQueryWithOROperatorWithValidMultipleSubTypeValueInQSQWithLogicalOR() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json", "/elasticsearch/data/dnpUserSubType_Nested1.data.json"));

        Query query = new Query();
        query.setLogicalOperator(ESLogicalOperatorEnum.OR);
        query.setQueryStringQuery("subType:ext_custom AND subType:ext_custom_1");
        query.setNestedQuery("tlqe\\:dnpUserWithNestedType.phones.ext_Phone:\"phone\" OR tlqe\\:dnpUserWithNestedType.ext_membershipDetails.ext_membershipType:\"type2\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }

    @Test
    public void testSearchWithNestedQueryWithANDOperatorWithValidSubTypeValueInQSQ() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json", "/elasticsearch/data/dnpUserSubType_Nested1.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom_1 OR subType:ext_custom");
        query.setNestedQuery("tlqe\\:dnpUserWithNestedType.phones.ext_Phone:\"phone\" AND tlqe\\:dnpUserWithNestedType.ext_membershipDetails.ext_membershipType:\"type1\"");
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType")
                .withQuery(query)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }

    @Test
    public void testSearchWithNestedQueriesWithValidSubTypeValueInQSQ() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubTypeNested.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_Nested.data.json", "/elasticsearch/data/dnpUserSubType_Nested1.data.json"));

        Map<String, String> nestedQueries = new HashMap<>();
        nestedQueries.put("tlqe:dnpUserWithNestedType.ext_membershipDetails","tlqe\\:dnpUserWithNestedType.ext_membershipDetails.ext_membershipType:\"type2\"");

        QueryObject queryObject = QueryObject.builder("tlqe:dnpUserWithNestedType", "subType:ext_custom_1", nestedQueries)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysNested);
    }


    @Test
    public void testSortingWithValidMultipleSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json", "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(subType:ext_custom_1 OR subType:ext_custom)");


        String sortingQuery = "{\"sort\":[{\"tlqe:dnpUser.ext_membershipDetails.ext_membershipPrice\":{\"order\":\"desc\", \"nested\": {\"path\": \"tlqe:dnpUser.ext_membershipDetails\"}}}]}";
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withSortingQuery(sortingQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() -> defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());

        //Assert
        assertEquals(searchResponse.isFailure(), true);
        searchResponse.onFailure(err -> {
            assertEquals(err.getClass(), RuntimeException.class);
            assertEquals(err.getMessage(), "com.tracelink.dnp.api.exceptions.BadRequestException: A single valid subtype is expected to be specified"
                    + " when a custom attribute"
                    + " is part of sorting or aggregation query.");
        });

        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSortingWithNoSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json", "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(subType:ext_custom_1 OR subType:ext_custom)");


        String sortingQuery = "{\"sort\":[{\"tlqe:dnpUser.ext_membershipDetails.ext_membershipPrice\":{\"order\":\"desc\", \"nested\": {\"path\": \"tlqe:dnpUser.ext_membershipDetails\"}}}]}";
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withSortingQuery(sortingQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() -> defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());
        //Assert
        assertEquals(searchResponse.isFailure(), true);
        searchResponse.onFailure(err -> {
            assertEquals(err.getClass(), RuntimeException.class);
            assertEquals(err.getMessage(), "com.tracelink.dnp.api.exceptions.BadRequestException: A single valid subtype is expected to be specified"
                    + " when a custom attribute"
                    + " is part of sorting or aggregation query.");
        });
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSortingWithValidSingleSubTypeCustomTypeDef() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom");


        String sortingQuery = "{\"sort\":[{\"tlqe:dnpUser.ext_membershipDetails.ext_membershipPrice\":{\"order\":\"desc\", \"nested\": {\"path\": \"tlqe:dnpUser.ext_membershipDetails\"}}}]}";
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withSortingQuery(sortingQuery)
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(2, searchResponse.getHits().getTotalHits().value);

        assertEquals(22, ((HashMap<String, Object>)((List<Object>)((HashMap<String, Object>) searchResponse.getHits().getHits()[0]
                .getSourceAsMap().get("tlqe:dnpUser")).get("ext_membershipDetails")).get(0))
                .get("ext_membershipPrice"));

        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testAggregationWithValidMultipleSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json", "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(subType:ext_custom_1 OR subType:ext_custom)");

        String aggregationQuery = "{\"aggs\": {\"total_custAttr\":{\"sum\":{\"field\":\"tlqe:dnpUser.ext_CustAttrInt\"}}}}";
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withAggregationQuery(aggregationQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() -> defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());

        //Assert
        assertEquals(true, searchResponse.isFailure());
        searchResponse.onFailure(err -> {
            assertEquals(err.getClass(), RuntimeException.class);
            assertEquals(err.getMessage(), "com.tracelink.dnp.api.exceptions.BadRequestException: A single valid subtype is expected to be specified"
                    + " when a custom attribute"
                    + " is part of sorting or aggregation query.");
        });

        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testAggregationWithNoSubType() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json", "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(subType:ext_custom_1 OR subType:ext_custom)");


        String aggregationQuery = "{\"aggs\": {\"total_custAttr\":{\"sum\":{\"field\":\"tlqe:dnpUser.ext_CustAttrInt\"}}}}";
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withAggregationQuery(aggregationQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() -> defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet());

        //Assert
        assertEquals(true, searchResponse.isFailure());
        searchResponse.onFailure(err -> {
            assertEquals(err.getClass(), RuntimeException.class);
            assertEquals(err.getMessage(), "com.tracelink.dnp.api.exceptions.BadRequestException: A single valid subtype is expected to be specified"
                    + " when a custom attribute"
                    + " is part of sorting or aggregation query.");
        });
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithIncludeFieldsForCustomAttributes() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom");

        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withIncludeFields("tlqe:dnpUser.ext_CustAttr")
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(2, searchResponse.getHits().getTotalHits().value);
        assertTrue(searchResponse.getHits().getHits()[0].getSourceAsString().contains("ext_CustAttr"));
        assertFalse(searchResponse.getHits().getHits()[0].getSourceAsString().contains("phone"));
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    /***
     * Ensure that on search the complex rft type defs are excluded from being returned to the user
     * even if they exist in ES.
     * @throws Exception
     */
    @Test
    public void testSearchWithExcludeFieldsForComplexAttributes() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_4.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom");

        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withIncludeFields("tlqe:dnpUser.ext_CustAttr")
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        assertTrue(!searchResponse.getHits().getHits()[0]
                .getSourceAsString().matches("." + COMPLEX_RFT_PROPERTIES_PATTERN));
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    /***
     * Ensure that on get the complex rft type defs are excluded from being returned to the user
     * even if they exist in ES.
     * @throws Exception
     */
    @Test
    public void testSearchWithExcludeFieldsOnGetForComplexAttributes() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_4.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom");

        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withIncludeFields("tlqe:dnpUser.ext_CustAttr")
                .build();

        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();

        //Assert
        assertEquals(1, searchResponse.getHits().getTotalHits().value);
        assertTrue(!searchResponse.getHits().getHits()[0].getSourceAsString()
                .matches("." + COMPLEX_RFT_PROPERTIES_PATTERN));
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithExcludeFieldsForCustomAttributes() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
         PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
         String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
         ObjectMapper objectMapper = new ObjectMapper();
         ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                 = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
         PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                 .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
         loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom");

        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withExcludeFields("tlqe:dnpUser.ext_CustAttrInt")
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals("Search returned incorrect number of hits", 2, searchResponse.getHits().getHits().length);
        assertTrue(searchResponse.getHits().getHits()[0].getSourceAsString().contains("high-school"));
        assertFalse(searchResponse.getHits().getHits()[0].getSourceAsString().contains("ext_CustAttrInt"));
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithIncludeFieldsForCustomAttributesMultipleSubtype() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(subType:ext_custom OR subType:ext_custom_1)");

        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withIncludeFields("tlqe:dnpUser.ext_CustAttrInt")
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(4, searchResponse.getHits().getTotalHits().value);
        assertTrue(searchResponse.getHits().getHits()[0].getSourceAsString().contains("ext_CustAttrInt"));
        assertFalse(searchResponse.getHits().getHits()[0].getSourceAsString().contains("phone"));
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchWithExcludeFieldsForCustomAttributesMultipleSubtype() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType.data.json" , "/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        Query query = new Query();
        query.setQueryStringQuery("(subType:ext_custom OR subType:ext_custom_1)");

        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withExcludeFields("tlqe:dnpUser.ext_CustAttrInt")
                .build();
        SearchResponse searchResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                .blockingGet();
        //Assert
        assertEquals(4, searchResponse.getHits().getTotalHits().value);
        assertTrue(searchResponse.getHits().getHits()[0].getSourceAsString().contains("high-school"));
        assertFalse(searchResponse.getHits().getHits()[0].getSourceAsString().contains("ext_CustAttrInt"));
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchForQsQWithValidSubTypeProviderNameSet() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "/withProviderNameSet/SMDM_CUSTOMIZATION_TABLE-ext_TLID_subTypeA.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        PowerMockito.doReturn(Completable.complete())
                        .when(SubTypeUtils.class, "validateSubTypeFieldAgainstSchema",
                                any(), any(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser-ext_TLID_subTypeA.data.json"));

        String queryStringQuery = "subType:ext_TLID_subTypeA AND tlqe\\:dnpUser.ext_TLID_CustAttr:cust";
        QueryObject queryObject = QueryObject.builder("tlqe:dnpUser", queryStringQuery)
                .build();
        Try<SearchResponse> searchResponse = Try.of(() -> defaultElasticsearchClientRx
                .search(ESIndexTypeEnum.MUTABLE, queryObject).blockingGet());

        assertEquals(1, searchResponse.get().getHits().getTotalHits().value);
        Arrays.stream(searchResponse.get().getHits().getHits()).map(hit -> {
            //Make sure that for Gen 2, the response doesn't contain the entire field, but the subtype# is removed.
            assertEquals(false, hit.getSourceAsString().contains("ext_TLID_subTypeA#ext_TLID_CustAttr"));
            return hit;
        });
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testReadResponseWithDuplicatedAttributesAtTheSameLevel() throws Exception {
        //This is a production use-case where we had something like the following structure under one node:
        //ext_city: null
        //ext_TL_someSubtype#ext_city: "Valid City".
        //So when the ext_TL_someSubtype prefix was removed, this resulted in two elements in one jsonObject with same key,
        //causing an exception.

        System.out.println("***** " + name.getMethodName() + " *****");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        Query query = new Query();
        query.setQueryStringQuery("subType:ext_custom_1");

        String aggregationQuery = "{\"aggs\": {\"total_custAttr\":{\"sum\":{\"field\":\"tlqe:dnpUser.ext_CustAttrInt\"}}}}";
        QueryObject queryObject = QueryObject.builder(new String[]{"tlqe:dnpUser"})
                .withQuery(query)
                .withAggregationQuery(aggregationQuery)
                .build();
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/dnpCitySameFieldTwiceUnderOneNode.data.json");

        org.opensearch.action.search.SearchResponse searchResponse = org.opensearch.action.search.SearchResponse.fromXContent(
                JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        try {
            SearchResponse finalParsedResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObject)
                    .blockingGet();
        } catch (JSONException ex) {
            if (ex.getMessage().contains("Duplicate key")) {
                fail("All null fields from the payload should be removed and there shouldn't be any duplicates detected");
            }
        }
    }

    @Test
    public void testSearchWithSAYTField() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json",
                "/elasticsearch/data/dnpUser3.data.json"));

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "tlqe\\:dnpUser.college:scho")
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(3, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456",
                compartmentPrefix + "tlqe:dnpUser_789"));
    }

    /**
     * Tests the indexing of vector base type documents into Elasticsearch.
     * @throws Exception if any error occurs during test execution
     */
    @Test
    public void testIndexVectorRequest() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        SmdmRedisSchemaEntry mockRedisEntry = createMockRedisEntry();
        mockStatic(SmdmRedisClient.class);
        PowerMockito.when(SmdmRedisClient.getBaseObjectTypeDetails(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(mockRedisEntry));

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        int num_to_index = 1;
        String payload = ResourceUtils.loadResource("elasticsearch/data/testPersisterEngine20.json");
        List<String> docs = List.of(payload);

        Single<BulkResponse> response = defaultElasticsearchClientRx.index(ESIndexTypeEnum.VECTOR, docs);
        BulkResponse bulkResponse = response.blockingGet();

        Assert.assertNotNull(bulkResponse);
        assertFalse(bulkResponse.hasFailures());
        Assert.assertEquals(bulkResponse.getItems().length, num_to_index);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 1, 0);

        Single<BulkResponse> response1 = defaultElasticsearchClientRx.index(ESIndexTypeEnum.VECTOR, docs);
        BulkResponse bulkResponse1 = response1.blockingGet();

        Assert.assertNotNull(bulkResponse1);
        assertFalse(bulkResponse1.hasFailures());
        Assert.assertEquals(bulkResponse1.getItems().length, num_to_index);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 2, 0);
    }

    /**
     * Tests the indexing of vector sub type documents into Elasticsearch.
     * @throws Exception if any error occurs during test execution
     */
    @Test
    public void testIndexVectorSubTypeRequest() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        SmdmRedisSchemaEntry mockRedisEntry = createMockSubTypeRedisEntry();
        mockStatic(SmdmRedisClient.class);
        PowerMockito.when(SmdmRedisClient.getSubObjectTypeDetails(anyString(), anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(mockRedisEntry));

        // get previous metrics
        var previousCounterValues = getCounterValues(ElasticsearchMetricsEnum.INDEX);
        var previousTimerValues = getTimerValues(ElasticsearchMetricsEnum.INDEX);

        int num_to_index = 1;
        String payload = ResourceUtils.loadResource("elasticsearch/data/testPersisterEngineSubType.json");
        List<String> docs = List.of(payload);

        Single<BulkResponse> response = defaultElasticsearchClientRx.index(ESIndexTypeEnum.VECTOR, docs);
        BulkResponse bulkResponse = response.blockingGet();

        Assert.assertNotNull(bulkResponse);
        assertFalse(bulkResponse.hasFailures());
        Assert.assertEquals(bulkResponse.getItems().length, num_to_index);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 1, 0);

        Single<BulkResponse> response1 = defaultElasticsearchClientRx.index(ESIndexTypeEnum.VECTOR, docs);
        BulkResponse bulkResponse1 = response1.blockingGet();

        Assert.assertNotNull(bulkResponse1);
        assertFalse(bulkResponse1.hasFailures());
        Assert.assertEquals(bulkResponse1.getItems().length, num_to_index);

        // verify metrics
        verifyMetrics(ElasticsearchMetricsEnum.INDEX, previousCounterValues, previousTimerValues, 2, 0);
    }

    /**
     * Creates a mock Redis schema entry for base object type testing.
     */
    private SmdmRedisSchemaEntry createMockRedisEntry() {
        SmdmRedisSchemaEntry redisEntry = new SmdmRedisSchemaEntry();
        redisEntry.setModel("{\"id\":\"11263b8a-0f2a-48b6-86e4-444800588daa\",\"schemaId\":\"metadata-manager:objectType\",\"schemaVersion\":13,\"dataVersion\":2,\"objectType\":\"metadata-manager:objectType\",\"createdByUserId\":\"babc2190-5609-11ee-a0e5-0242ac110029\",\"creationDateTime\":1758361509800,\"lastUpdatedByUserId\":\"babc2190-5609-11ee-a0e5-0242ac110029\",\"lastUpdatedDateTime\":1758361573055,\"contextualOwnerId\":\"00000000-0000-0000-0000-000000000000\",\"ownerId\":\"00000000-0000-0000-0000-000000000000\",\"data\":{\"schemaGenSpecs\":{\"schemaGenS3TypeDefinition\":{\"generateS3Schema\":false},\"schemaGenGraphqlTypeDefinition\":{\"generateGraphqlSchema\":true},\"schemaGenRdsTypeDefinition\":{\"generateRdsSchema\":false},\"schemaGenElasticSearchTypeDefinition\":{\"generateElasticSearchSchema\":true},\"schemaGenTldbTypeDefinition\":{\"generateTldbSchema\":true,\"javaInterfaces\":[],\"isETFormat\":false}},\"isTransaction\":true,\"objectTypeVersion\":1,\"customizable\":false,\"objectTypeContainsRelationship\":[],\"objectType\":\"demo-motd:testPersisterEngine20\",\"schemaGen\":{\"javaInterfaces\":[]},\"owningApplicationId\":\"0c6dac05-e828-4a53-ab6e-c82aa50b2647\",\"indexes\":[{\"indexStyle\":\"DNP\",\"indexValues\":[],\"indexCategory\":\"VECTORDB_EMBEDDING\",\"indexDataType\":\"string\",\"indexName\":\"indexExtractedTerms\",\"isEmptyAllowed\":false,\"fields\":[\"/demo-motd:testPersisterEngine20/extractedTerms\"]}],\"isTypedef\":false,\"objectTypeContainsAttribute\":[{\"customizable\":false,\"displayIdentity\":false,\"objectType\":\"extractedTerms\",\"attributeToId\":\"8aec4d1b-639d-4fe2-afa0-c66c94a083f5\",\"enumValues\":[],\"fieldTypeProperties\":{\"isCollection\":false,\"commonProperties\":{\"displayName\":\"Expiry Bucket\",\"name\":\"extractedTerms\",\"isAuthorOrConsumerInputToOperation\":false,\"cloneAction\":\"DO_NOT_CLONE\"},\"fieldType\":\"rftBoolean\",\"typeSpecificPropertiesBoolean\":{\"defaultSelectionState\":\"SELECTED\",\"textWhenNotSelected\":\"Set\",\"isOptionalTextEnabled\":true,\"textWhenSelected\":\"This is text whrn selected\",\"disableClearing\":false,\"textWhenNotSet\":\"This is not set\"}},\"dataVersion\":1,\"dataMesh\":{\"isDataMeshFact\":false,\"isAudited\":false},\"fieldRules\":{\"limitListItem\":[],\"notEditableOnConditionRules\":[],\"requiredOnConditionRules\":[],\"invisibleOnConditionRules\":[],\"limitListItemOnConditionRules\":[]},\"luceneStore\":false,\"isArray\":false}],\"openSearchIndexType\":\"MUTABLE\",\"providerName\":\"PROMETHEUSAPP\",\"objectTypePersisterEngine\":\"OPENSEARCH\",\"owningModule\":\"demo-motd\",\"queryCacheScopeFields\":[],\"display\":{\"name\":\"Test SubType BOT Editor\",\"description\":\"testBLEmptyBaseType\"},\"dataMesh\":{\"isDataMeshFact\":false,\"isAudited\":false},\"includes\":[],\"objectTypeClass\":\"PRIMARY\",\"objectTypeState\":\"RELEASED\",\"isProcessObject\":true,\"isSemanticSearchEnabled\":true,\"objectTypeContainsObjectType\":[]},\"dataSource\":\"dataCache\",\"isFresh\":true}");
        redisEntry.setSchema("test-schema");
        redisEntry.setVdbSchema("{\n  \"es_type\" : \"object\",\n  \"schemaType\" : \"vectordb\",\n  \"typeOfSchema\" : \"type\",\n  \"schemaId\" : \"masterSchema\",\n  \"schemaVersion\" : 1,\n  \"dataVersion\" : 1,\n  \"objectTypeSchemaVersion\" : 1,\n  \"objectTypeSchemaSubversion\" : 1758361954074,\n  \"isDocument\" : false,\n  \"openSearchIndexType\" : \"MUTABLE\",\n  \"id\" : \"demo-motd:testPersisterEngine20\",\n  \"objectType\" : \"demo-motd:testPersisterEngine20\",\n  \"baseSchema\" : \"demo-motd:testPersisterEngine20:v1\",\n  \"indexToSchema\" : \"demo-motd:testPersisterEngine20:v1\",\n  \"keyToSchema\" : \"demo-motd:testPersisterEngine20:v1\",\n  \"definitions\" : {\n    \"demo-motd:testPersisterEngine20\" : {\n      \"es_type\" : \"object\",\n      \"properties\" : {\n        \"extractedTerms\" : {\n          \"es_type\" : \"boolean\"\n        }\n      }\n    }\n  },\n  \"properties\" : {\n    \"subType\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"id\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"schemaId\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"contextualOwnerId\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"appName\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"dataspace\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"schemaVersion\" : {\n      \"es_type\" : \"integer\"\n    },\n    \"dataVersion\" : {\n      \"es_type\" : \"integer\"\n    },\n    \"objectType\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"name of type definition\"\n    },\n    \"createdByUserId\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"userId who creates the objectType\"\n    },\n    \"creationDateTime\" : {\n      \"es_type\" : \"long\",\n      \"description\" : \"date created in Epoch time format\"\n    },\n    \"lastUpdatedByUserId\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"userId who updates the objectType\"\n    },\n    \"lastUpdatedDateTime\" : {\n      \"es_type\" : \"long\",\n      \"description\" : \"date created in Epoch time format\"\n    },\n    \"currentBaseState\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"Workflow BaseState used by Workflow API\"\n    },\n    \"currentSubState\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"WorkFlow SubState used by Workflow API\"\n    },\n    \"subWorkflowName\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"SubWorkFlow name used by Workflow API\"\n    },\n    \"tiebreakerId\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"reasoningArtifactId\" : {\n      \"es_type\" : \"text\"\n    },\n    \"ownerId\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"Owning company of application\"\n    },\n    \"demo-motd:testPersisterEngine20\" : {\n      \"$ref\" : \"#/definitions/demo-motd:testPersisterEngine20\"\n    }\n  },\n  \"required\" : [ \"id\", \"schemaId\", \"schemaVersion\", \"objectType\", \"demo-motd:testPersisterEngine20\" ],\n  \"indexes\" : [ {\n    \"indexName\" : \"indexExtractedTerms\",\n    \"unique\" : false,\n    \"asc\" : false,\n    \"fieldSeparator\" : \"\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_EMBEDDING\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/demo-motd:testPersisterEngine20/extractedTerms\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-schemaId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/schemaId\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-currentBaseState\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/currentBaseState\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-dataspace\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/dataspace\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-ownerId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/ownerId\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-currentSubState\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/currentSubState\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-lastUpdatedByUserId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/lastUpdatedByUserId\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-id\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/id\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-createdByUserId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/createdByUserId\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-objectType\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/objectType\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-appName\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/appName\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-subType\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/subType\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-contextualOwnerId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/contextualOwnerId\" ]\n  } ]\n}");
        redisEntry.setVdbMapping("{\n  \"properties\" : {\n    \"subType\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"id\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"schemaId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"appName\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"dataspace\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"contextualOwnerId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"schemaVersion\" : {\n      \"type\" : \"integer\",\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"dataVersion\" : {\n      \"type\" : \"integer\",\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"objectType\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"createdByUserId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"creationDateTime\" : {\n      \"type\" : \"long\",\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"lastUpdatedByUserId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"lastUpdatedDateTime\" : {\n      \"type\" : \"long\",\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"currentBaseState\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"currentSubState\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"subWorkflowName\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"tiebreakerId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"ownerId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"demo-motd:testPersisterEngine20\" : {\n      \"properties\" : {\n        \"extractedTerms\" : {\n          \"type\" : \"text\"        }\n      }\n    }\n  }\n}");
        return redisEntry;
    }

    /**
     * Creates a mock Redis schema entry for sub type testing.
     */
    private SmdmRedisSchemaEntry createMockSubTypeRedisEntry() {
        SmdmRedisSchemaEntry redisEntry = new SmdmRedisSchemaEntry();
        redisEntry.setModel("{\"id\":\"11263b8a-0f2a-48b6-86e4-444800588daa\",\"schemaId\":\"metadata-manager:objectType\",\"schemaVersion\":13,\"dataVersion\":2,\"objectType\":\"metadata-manager:objectType\",\"createdByUserId\":\"babc2190-5609-11ee-a0e5-0242ac110029\",\"creationDateTime\":1758361509800,\"lastUpdatedByUserId\":\"babc2190-5609-11ee-a0e5-0242ac110029\",\"lastUpdatedDateTime\":1758361573055,\"contextualOwnerId\":\"00000000-0000-0000-0000-000000000000\",\"ownerId\":\"00000000-0000-0000-0000-000000000000\",\"data\":{\"schemaGenSpecs\":{\"schemaGenS3TypeDefinition\":{\"generateS3Schema\":false},\"schemaGenGraphqlTypeDefinition\":{\"generateGraphqlSchema\":true},\"schemaGenRdsTypeDefinition\":{\"generateRdsSchema\":false},\"schemaGenElasticSearchTypeDefinition\":{\"generateElasticSearchSchema\":true},\"schemaGenTldbTypeDefinition\":{\"generateTldbSchema\":true,\"javaInterfaces\":[],\"isETFormat\":false}},\"isTransaction\":true,\"objectTypeVersion\":1,\"customizable\":false,\"objectTypeContainsRelationship\":[],\"objectType\":\"demo-motd:testPersisterEngine20\",\"schemaGen\":{\"javaInterfaces\":[]},\"owningApplicationId\":\"0c6dac05-e828-4a53-ab6e-c82aa50b2647\",\"indexes\":[{\"indexStyle\":\"DNP\",\"indexValues\":[],\"indexCategory\":\"VECTORDB_EMBEDDING\",\"indexDataType\":\"string\",\"indexName\":\"indexExtractedTerms\",\"isEmptyAllowed\":false,\"fields\":[\"/demo-motd:testPersisterEngine20/extractedTerms\"]}],\"isTypedef\":false,\"objectTypeContainsAttribute\":[{\"customizable\":false,\"displayIdentity\":false,\"objectType\":\"extractedTerms\",\"attributeToId\":\"8aec4d1b-639d-4fe2-afa0-c66c94a083f5\",\"enumValues\":[],\"fieldTypeProperties\":{\"isCollection\":false,\"commonProperties\":{\"displayName\":\"Expiry Bucket\",\"name\":\"extractedTerms\",\"isAuthorOrConsumerInputToOperation\":false,\"cloneAction\":\"DO_NOT_CLONE\"},\"fieldType\":\"rftBoolean\",\"typeSpecificPropertiesBoolean\":{\"defaultSelectionState\":\"SELECTED\",\"textWhenNotSelected\":\"Set\",\"isOptionalTextEnabled\":true,\"textWhenSelected\":\"This is text whrn selected\",\"disableClearing\":false,\"textWhenNotSet\":\"This is not set\"}},\"dataVersion\":1,\"dataMesh\":{\"isDataMeshFact\":false,\"isAudited\":false},\"fieldRules\":{\"limitListItem\":[],\"notEditableOnConditionRules\":[],\"requiredOnConditionRules\":[],\"invisibleOnConditionRules\":[],\"limitListItemOnConditionRules\":[]},\"luceneStore\":false,\"isArray\":false}],\"openSearchIndexType\":\"MUTABLE\",\"providerName\":\"PROMETHEUSAPP\",\"objectTypePersisterEngine\":\"OPENSEARCH\",\"owningModule\":\"demo-motd\",\"queryCacheScopeFields\":[],\"display\":{\"name\":\"Test SubType BOT Editor\",\"description\":\"testBLEmptyBaseType\"},\"dataMesh\":{\"isDataMeshFact\":false,\"isAudited\":false},\"includes\":[],\"objectTypeClass\":\"PRIMARY\",\"objectTypeState\":\"RELEASED\",\"isProcessObject\":true,\"isSemanticSearchEnabled\":true,\"objectTypeContainsObjectType\":[]},\"dataSource\":\"dataCache\",\"isFresh\":true}");
        redisEntry.setSchema("test-schema");
        redisEntry.setVdbSchema("{\n  \"es_type\" : \"object\",\n  \"schemaType\" : \"vectordb\",\n  \"typeOfSchema\" : \"type\",\n  \"schemaId\" : \"masterSchema\",\n  \"schemaVersion\" : 1,\n  \"dataVersion\" : 1,\n  \"objectTypeSchemaVersion\" : 1,\n  \"objectTypeSchemaSubversion\" : 1758361954074,\n  \"isDocument\" : false,\n  \"openSearchIndexType\" : \"MUTABLE\",\n  \"id\" : \"demo-motd:testPersisterEngine20\",\n  \"objectType\" : \"demo-motd:ext_PROMETHEUSAPP_testWorkingStandardSub1\",\n  \"baseSchema\" : \"demo-motd:testPersisterEngine20:v1\",\n  \"indexToSchema\" : \"demo-motd:testPersisterEngine20:v1\",\n  \"keyToSchema\" : \"demo-motd:testPersisterEngine20:v1\",\n  \"definitions\" : {\n    \"demo-motd:testPersisterEngine20\" : {\n      \"es_type\" : \"object\",\n      \"properties\" : {\n        \"extractedTerms\" : {\n          \"es_type\" : \"boolean\"\n        }\n      }\n    }\n  },\n  \"properties\" : {\n    \"subType\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"id\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"schemaId\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"contextualOwnerId\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"appName\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"dataspace\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"schemaVersion\" : {\n      \"es_type\" : \"integer\"\n    },\n    \"dataVersion\" : {\n      \"es_type\" : \"integer\"\n    },\n    \"objectType\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"name of type definition\"\n    },\n    \"createdByUserId\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"userId who creates the objectType\"\n    },\n    \"creationDateTime\" : {\n      \"es_type\" : \"long\",\n      \"description\" : \"date created in Epoch time format\"\n    },\n    \"lastUpdatedByUserId\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"userId who updates the objectType\"\n    },\n    \"lastUpdatedDateTime\" : {\n      \"es_type\" : \"long\",\n      \"description\" : \"date created in Epoch time format\"\n    },\n    \"currentBaseState\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"Workflow BaseState used by Workflow API\"\n    },\n    \"currentSubState\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"WorkFlow SubState used by Workflow API\"\n    },\n    \"subWorkflowName\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"SubWorkFlow name used by Workflow API\"\n    },\n    \"tiebreakerId\" : {\n      \"es_type\" : \"keyword\"\n    },\n    \"reasoningArtifactId\" : {\n      \"es_type\" : \"text\"\n    },\n    \"ownerId\" : {\n      \"es_type\" : \"keyword\",\n      \"description\" : \"Owning company of application\"\n    },\n    \"demo-motd:testPersisterEngine20\" : {\n      \"$ref\" : \"#/definitions/demo-motd:testPersisterEngine20\"\n    }\n  },\n  \"required\" : [ \"id\", \"schemaId\", \"schemaVersion\", \"objectType\", \"demo-motd:testPersisterEngine20\" ],\n  \"indexes\" : [ {\n    \"indexName\" : \"indexExtractedTerms\",\n    \"unique\" : false,\n    \"asc\" : false,\n    \"fieldSeparator\" : \"\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_EMBEDDING\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/demo-motd:testPersisterEngine20/extractedTerms\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-schemaId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/schemaId\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-currentBaseState\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/currentBaseState\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-dataspace\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/dataspace\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-ownerId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/ownerId\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-currentSubState\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/currentSubState\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-lastUpdatedByUserId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/lastUpdatedByUserId\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-id\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/id\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-createdByUserId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/createdByUserId\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-objectType\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/objectType\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-appName\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/appName\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-subType\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/subType\" ]\n  }, {\n    \"indexName\" : \"index-vectorkw-contextualOwnerId\",\n    \"unique\" : false,\n    \"asc\" : true,\n    \"fieldSeparator\" : \"_\",\n    \"indexValues\" : [ ],\n    \"dataType\" : \"string\",\n    \"style\" : \"DNP\",\n    \"category\" : \"VECTORDB_KEYWORD\",\n    \"isEmptyAllowed\" : false,\n    \"fields\" : [ \"/contextualOwnerId\" ]\n  } ]\n}");
        redisEntry.setVdbMapping("{\n  \"properties\" : {\n    \"subType\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"id\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"schemaId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"appName\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"dataspace\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"contextualOwnerId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"schemaVersion\" : {\n      \"type\" : \"integer\",\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"dataVersion\" : {\n      \"type\" : \"integer\",\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"objectType\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"createdByUserId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"creationDateTime\" : {\n      \"type\" : \"long\",\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"lastUpdatedByUserId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"lastUpdatedDateTime\" : {\n      \"type\" : \"long\",\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"currentBaseState\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"currentSubState\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"subWorkflowName\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"tiebreakerId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"ownerId\" : {\n      \"type\" : \"keyword\",\n      \"fields\" : {\n        \"normalized\" : {\n          \"type\" : \"keyword\",\n          \"normalizer\" : \"lowercase\"\n        }\n      },\n      \"index\" : true,\n      \"store\" : true\n    },\n    \"demo-motd:testPersisterEngine20\" : {\n      \"properties\" : {\n        \"extractedTerms\" : {\n          \"type\" : \"text\"\n        }\n      }\n    }\n  }\n}");
        return redisEntry;
    }

    @Test
    public void testSearchWithSAYTFieldWithFuzzyMatch() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUser1.data.json",
                "/elasticsearch/data/dnpUser2.data.json",
                "/elasticsearch/data/dnpUser3.data.json"));
        Thread.sleep(3000);
        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "tlqe\\:dnpUser.college:scholo2~2")
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(3, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, List.of(compartmentPrefix + "tlqe:dnpUser_123",
                compartmentPrefix + "tlqe:dnpUser_456",
                compartmentPrefix + "tlqe:dnpUser_789"));
    }

    @Test
    public void testSearchFuzzyQuery() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json"));

        Thread.sleep(3000);
        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "tlqe\\:dnpUser.email:halmet~2")
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(1, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchMultipleValuesAgainstKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "tlqe\\:dnpUser.email:(\"hamlet\" \"sonata-3\")")
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(2, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchMultipleValuesWithORAgainstKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "tlqe\\:dnpUser.email:(\"hamlet\" OR \"sonata-3\")")
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(2, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchMultipleValuesWithoutQuotesAgainstKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "tlqe\\:dnpUser.email:(hamlet sonata-3)")
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(2, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    @Test
    public void testSearchMultipleValuesWithoutQuotesWithORAgainstKeyword() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String redisResponse = ResourceUtils.loadResource("/redis/SMDM_CUSTOMIZATION_TABLE-dnpUserSubType.json");
        ObjectMapper objectMapper = new ObjectMapper();
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        loadData(defaultElasticsearchClientRx, List.of("/elasticsearch/data/dnpUserSubType_1.data.json",
                "/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_3.data.json"));

        QueryObject queryObjectWithNestedQueryObject = QueryObject.builder("tlqe:dnpUser", "tlqe\\:dnpUser.email:(hamlet OR sonata-3)")
                .build();
        SearchResponse nestedQueryResponse = defaultElasticsearchClientRx.search(ESIndexTypeEnum.MUTABLE, queryObjectWithNestedQueryObject)
                .blockingGet();
        assertEquals(2, nestedQueryResponse.getHits().getTotalHits().value);
        deleteData(defaultElasticsearchClientRx, defaultKeysSubType);
    }

    enum ActionType {
        UPDATE, DELETE, GET
    }

    /**
     * Builds a flat ArrayNode of N vectors, each with the given dimension.
     * Structure: [[v0_0..v0_d], [v1_0..v1_d], ...]
     * This is what transformFlatVectorArray expects.
     */
    private ArrayNode buildMockEmbedding(int numVectors, int dimension) {
        ObjectMapper mapper = Json.IMPL.getMapper();
        ArrayNode embedding = mapper.createArrayNode();
        for (int i = 0; i < numVectors; i++) {
            ArrayNode vector = mapper.createArrayNode();
            for (int j = 0; j < dimension; j++) {
                vector.add(0.1 * (j + 1));
            }
            embedding.add(vector);
        }
        return embedding;
    }
}
