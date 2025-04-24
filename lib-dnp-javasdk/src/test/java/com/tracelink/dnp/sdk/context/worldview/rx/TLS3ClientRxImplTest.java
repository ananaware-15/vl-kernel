package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.*;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.*;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchCoreClientFactory;
import com.tracelink.dnp.sdk.context.worldview.utils.*;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.rule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.client.*;
import org.elasticsearch.common.xcontent.XContentFactory;
import org.junit.*;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.BDDMockito;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.RequestCharged;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.time.Instant;
import java.util.*;
import java.util.regex.Pattern;

import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.*;

@Ignore
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({XContentFactory.class, ElasticsearchCoreClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchUtils.class, ElasticsearchClientRxImpl.class, FeatureToggleClient.class, TransportClientRxImpl.class, ResponseException.class, SubTypeUtils.class})
public class TLS3ClientRxImplTest extends S3ClientTestBase {

    @Rule
    public final TestName name = new TestName();

    private static org.elasticsearch.client.RestHighLevelClient restHighLevelClient;
    private static io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient restHighLevelClientRx;
    private static ElasticsearchClientRxImpl defaultElasticsearchClientRx;
    private static ElasticsearchClientRxImpl accessControlDisabledElasticsearchClientRx;
    private static ContextLogger contextLogger;
    private static final Vertx vertx = Vertx.vertx();
    private static ElasticsearchContainer container;
    private static ClientSchemaManager clientSchemaManager;
    private static SolutionClient solutionClient;
    private static DnpContextRx dnpContextRx;
    private static TLS3ClientRx defaultTLS3ClientRx;
    private static ElasticsearchClientRxFactory elasticsearchClientRxFactory = PowerMockito.mock(ElasticsearchClientRxFactory.class);
    private final List<String> defaultData = List.of("/elasticsearch/data/dnpPlayer1.data.json",
            "/elasticsearch/data/dnpPlayer2.data.json",
            "/elasticsearch/data/dnpPlayer3.data.json");
    private final List<String> defaultSubTypeData = List.of("/elasticsearch/data/dnpUserSubType_2.data.json");
    private final List<String> defaultMultiSubTypeData = List.of("/elasticsearch/data/dnpUserSubType_2.data.json", "/elasticsearch/data/dnpUserSubType_1.data.json");

    private String compartmentPrefix = defaultOwnerId + "_" + defaultAppName + "_" + defaultDataspace + "_";
    private final List<String> defaultKeys = List.of(compartmentPrefix + "dnpPlayer_00001",
            compartmentPrefix + "dnpPlayer_00002",
            compartmentPrefix + "dnpPlayer_00003");
    private final List<String> defaultKeysNested = List.of(compartmentPrefix + "dnpUserWithNestedType_4564345345343535",
            compartmentPrefix + "dnpUserWithNestedType_4564000353450");
    private final List<String> defaultKeysSubType = List.of(compartmentPrefix + "tlqe:dnpUser_34", compartmentPrefix + "tlqe:dnpUser_12", compartmentPrefix + "tlqe:dnpUser_324");
    private static EventHeaders eventHeadersMock;
    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static MessageClientRx messageClientRxMock, messageClientRxFailingMock;
    private static SolutionClient solutionClientMock;
    private static EventClientRx eventClientRxMock;
    private static TLAuthzTokenClient tokenClientMock;
    private static int totalFactMessagesPublished = 0;
    private static WvAccessControls wvAccessControls;
    static S3ClientRxImpl s3ClientRxUnderTest;


    private static final String defaultAppName = "ESClientAppRx-Tester";
    private static final String defaultDataspace = "default";
    private static final String defaultOwnerId = "00000000-0000-0000-0000-000000000000";
    private static final String defaultContextualOwnerId = "contextualOwnerId";
    private static final String defaultPartnerNetworkNodeId = "partnerNetworkNodeId1";
    private static final String defaultProcessNetworkId = "processNetworkId1";
    private static final String defaultSolutionId = "defaultSolutionId";

    public static JsonObject jsonObject = new JsonObject()
            .put("schemaId", "user-schema.json")
            .put("schemaVersion", 1)
            .put("dataVersion", 123)
            .put("description", "hello world")
            .put("id", "id_1")
            .put("data", new JsonObject()
                    .put("firstName", "Donald")
                    .put("lastName", "Duck")
                    .put("phone", "1234567890")
                    .put("address", new JsonObject()
                            .put("addressLine1", "123 New Street")
                            .put("addressLine2", "Suite 100")
                            .put("city", "Boston")
                            .put("state", "Massachusetts")
                            .put("country", "USA")
                            .put("zip", 12345)
                    )
            );
    public static List<String> schemas = List.of(
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpPlayer.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/additional_schemas/dnpPlayer.schemaVersion2.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpCity.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/tlqe:dnpUser.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpNoMapping.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser1.schema.json"));

    @BeforeClass
    public static void init() throws Exception {
        intOS();
        initS3();
        initTLS3();
    }

    private static void initTLS3() {
         defaultTLS3ClientRx = new TLS3ClientRxImpl(
                defaultElasticsearchClientRx,
                s3ClientRxUnderTest,
                contextLogger);
    }

    private static Single<BulkResponse> mockBulkResponse() {
        return Single.just(new BulkResponse(new BulkItemResponse[1], 0));
    }

    private static void intOS() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticsearchClientRxImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        container = new ElasticsearchContainer(ELASTICSEARCH_DOCKER_IMAGE);
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new org.elasticsearch.client.RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);
        String elasticsearchEndpoint = "http://" + container.getHttpHostAddress();


        clientSchemaManager = loadSchemaValidator();

        //create the module context
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);

        restHighLevelClientRx = io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient
                .create(vertx, RestClient.builder(
                        HttpHost.create(container.getHttpHostAddress())));

        // default setting for ES client, if need to test things like access control with different ownerId
        // or token membership, please create an ES client with different params
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(defaultAppName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(defaultDataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(defaultOwnerId);
        Mockito.when(eventHeaders.contextualOwner()).thenReturn(defaultContextualOwnerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn("e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a");

        WvAccessControls ownerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        // init metric registry
        initWorldviewMetricRegistryMock(moduleContext);

        solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id())
                .thenReturn(defaultSolutionId);

        PowerMockito.when(elasticsearchClientRxFactory.getElasticsearchClient()).thenReturn(restHighLevelClient);
        PowerMockito.when(elasticsearchClientRxFactory.getElasticsearchRxClient()).thenReturn(restHighLevelClientRx);

        PowerMockito.when(elasticsearchClientRxFactory.getElasticsearchClient(anyBoolean())).thenReturn(restHighLevelClient);
        PowerMockito.when(elasticsearchClientRxFactory.getElasticsearchRxClient(anyBoolean())).thenReturn(restHighLevelClientRx);

        dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.solution()).thenReturn(solutionClient);
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(
                        FeatureToggleClient.check(anyString(), anyBoolean(), (DnpContextRx) anyObject()))
                .thenReturn(false);
        // default client is owner membership with linking enabled
        defaultElasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                ownerWvAccessControlsMock,
                restHighLevelClientRx,
                restHighLevelClient,
                worldviewMetricRegistryMock,
                Mockito.mock(RedisClient.class),
                dnpContextRx,
                elasticsearchClientRxFactory));

        WvAccessControls disabledWvAccessControlMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null),
                true,
                Sets.newHashSet(),
                contextLogger,
                true
        );

        accessControlDisabledElasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                disabledWvAccessControlMock,
                restHighLevelClientRx,
                restHighLevelClient,
                worldviewMetricRegistryMock,
                Mockito.mock(RedisClient.class),
                dnpContextRx,
                elasticsearchClientRxFactory));

        mockCustomizationFromRedis(defaultElasticsearchClientRx, clientSchemaManager);
        mockCustomizationFromRedis(accessControlDisabledElasticsearchClientRx, clientSchemaManager);

        PowerMockito.doReturn(mockBulkResponse()).when(defaultElasticsearchClientRx,
                "indexInternal", Mockito.any(), Mockito.anyList(),
                Mockito.any(), Mockito.any(), Mockito.anyBoolean());

        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext, contextLogger))
                .willReturn(Mockito.mock(AwsHub.class));
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        var testMapping = BaseElasticsearchClientTest.getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, defaultAppName, contextLogger))
                .willReturn(testMapping);
    }

    @Before
    public void setupFeatureClient(){
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(
                        FeatureToggleClient.check(anyString(), anyBoolean(), (DnpContextRx) anyObject()))
                .thenReturn(false);
    }

    @Before
    public void beforeEach() throws Exception {
        System.setProperty("elasticsearch.unit.testing", "true");
        PowerMockito.mockStatic(ElasticsearchCoreClientFactory.class);
        BDDMockito.given(ElasticsearchCoreClientFactory.getElasticsearchEndpoint(Mockito.any(AwsClientConfiguration.class)))
                .willReturn("http://" + container.getHttpHostAddress());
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

    public static ClientSchemaManager loadSchemaValidator() throws Exception {
        // initialize the schema validator
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);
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

        clientSchemaManager.loadSchema(clientSchemaManager.toRegistryInfoList(schemas).get());
        clientSchemaManager.loadSchema(clientSchemaManager.toRegistryInfoList(List.of(playerVersion2SchemaStr)).get());
        return clientSchemaManager;
    }

    public static void mockCustomizationFromRedis(ElasticsearchClientRxImpl esClient, ClientSchemaManager clientSchemaManager) throws Exception {
        PowerMockito.doAnswer(invocation -> {
            TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
            String schemaId = invocation.getArgument(1);
            org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper mapper = new org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper();
            List<String> schemasMatched = new ArrayList<>();
            for (String schemaStr : schemas) {
                org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode schema = mapper.readTree(schemaStr);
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


    enum ActionType {
        UPDATE, DELETE, GET
    }

    public static void initS3() throws Exception {
        initMocks();

        // load schemas
        schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"));

        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);

        s3ClientRxUnderTest = createMockClient(false, false);
       // s3ClientRxUnderTestFailing1 = createMockClient(true, false);
       // s3ClientRxUnderTestFailing2 = createMockClient(true, true);
    }

    private static void initMocks() {
        TestUtils.setupMicrometerMetrics();

        eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(defaultAppName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(defaultAppName);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(defaultOwnerId);

        dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);

        messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    totalFactMessagesPublished++;
                    return Completable.complete();
                });

        tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(defaultOwnerId);

        messageClientRxFailingMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxFailingMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.error(new BadRequestException("Failed to publish fact message"));
                });

        eventClientRxMock = Mockito.mock(EventClientRx.class);
        solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id())
                .thenReturn(defaultSolutionId);
    }
    private static  JsonObject createGetObjectResponse() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );
    }
    public static S3ClientRxImpl createMockClient(boolean shouldFactGenerationFail, boolean skipFailingTxInCaseOfErrors) throws Exception {

        S3ClientRxImpl client = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
                clientSchemaManager,
                dnpPolicyClientRxImplMock,
                solutionClientMock,
                Mockito.mock(RedisClient.class),
                eventClientRxMock,
                shouldFactGenerationFail ? messageClientRxFailingMock : messageClientRxMock,
                WvFactGenerationConfig.create(false, skipFailingTxInCaseOfErrors),
                wvAccessControls,
                contextLogger, moduleContext,
                cacheAdapterMock,
                dnpContextRxMock);

        S3ClientRxImpl clientUnderTest = spy(client);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", defaultOwnerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");
        PowerMockito.doReturn(Single.just(metadata))
                .when(clientUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        PowerMockito.doReturn(Single.just(createPutObjectResponse())).when(clientUnderTest,
                "putModeledObjectInternal", Mockito.any(), Mockito.anyString(),
                        Mockito.any(), Mockito.anyBoolean(), Mockito.any());

        PowerMockito.doReturn(Single.just(createGetObjectResponse())).when(clientUnderTest,
                "getModeledObjectInternal", any(), anyString());

        PowerMockito.when(clientUnderTest.getModeledObject(any(), anyString())).thenReturn(Maybe.just(createGetObjectResponse()));

        PowerMockito.doAnswer(invocation -> {
            TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
            String model = ResourceUtils.loadResource("s3/models/test-model.json");
            customization.setModel(model);
            String schemaId = invocation.getArgument(1);
            org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper mapper = new org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper();
            List<String> schemasMatched = new ArrayList<>();
            for (String schemaStr : schemas) {
                org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode schema = mapper.readTree(schemaStr);
                if (schema.get(JsonAttributes.OBJECT_TYPE).asText().equals(schemaId.split(".json")[0])) {
                    schemasMatched.add(schemaStr);
                }
            }
            List<SchemaRegistryInfo> schemaRegistryInfoList = clientSchemaManager.toRegistryInfoList(schemasMatched).get();
            clientSchemaManager.loadSchema(schemaRegistryInfoList);
            customization.setSchemaRegistryInfo(schemaRegistryInfoList.get(0));
            String rules = ResourceUtils.loadResource("s3/rules/test-rules.json");
            customization.setBusinessRuleValidatorManager(new BusinessRuleValidatorManager(rules, contextLogger));
            return Single.just(customization);
        }).when((BaseS3Client) clientUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString(), any(), anyString());

        return clientUnderTest;
    }

    //first check if S3ClientRx is working and then check is OSClient is working
    @Test
    public void testUpsertModeledObject() throws Exception {
        String testKey = "upsertModeledData";
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPSERT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPSERT_MODELED_OBJECT);
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );
        // put the object
        final PutObjectResponse[] putObjectOutput = {null};
        final JsonObject[] getObjectOutput = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    getObjectOutput[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
//        Assert.assertNull(getObjectOutput[0]);
        s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    putObjectOutput[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(putObjectOutput[0]);
        Assert.assertNull(err[0]);
        // get the object
        err[0] = null;
        empty[0] = false;
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    getObjectOutput[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(getObjectOutput[0]);          // expecting the result
        Assert.assertNull(err[0]);
        putObjectOutput[0] = null;
        Assert.assertEquals(getObjectOutput[0].getString("schemaId"), "user-schema.json");
        jsonObject.put("description", "hello world1");
        s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    putObjectOutput[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(putObjectOutput[0]);
        Assert.assertNull(err[0]);
        getObjectOutput[0] = null;
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    getObjectOutput[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(getObjectOutput[0]);          // expecting the result
        Assert.assertNull(err[0]);
        Assert.assertEquals(getObjectOutput[0].getString("description"), "hello world");
        // verify metrics
        verifyMetrics(S3MetricsEnum.UPSERT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 2, 0);
    }

private static PutObjectResponse createPutObjectResponse() {
    return PutObjectResponse.builder()
            .eTag("my-tag")
            .expiration(Instant.now().toString())
            .requestCharged(RequestCharged.REQUESTER)
            .versionId("version_1")
            .build();
}



    private static  JsonObject createGetObjectResponse1() {
        return JsonObject.fromJson("{}").get();
    }

    @Test
    public void testUpsertModeledObjectPutWithoutId() throws Exception {
        // Arrange
        String testKey = "upsertModeledData";

        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        WriteResultEntry expectedEntry = new WriteResultEntry("DYNAMIC#upsertModeledData", "my-tag", "version_1");

        // Act
        TestObserver<WriteResult> testObserver = defaultTLS3ClientRx.upsert(S3TypeEnum.DYNAMIC, ESIndexTypeEnum.MUTABLE, testKey, jsonObject, null)
                .test();

        // Assert
        testObserver.awaitCount(1);
        testObserver.assertNoErrors();
        testObserver.assertValue(response -> {
            WriteResultEntry actualEntry = response.documents.get(0);
            return expectedEntry.getId().equals(actualEntry.getId()) &&
                    expectedEntry.getS3VersionId().equals(actualEntry.getS3VersionId()) &&
                    expectedEntry.getS3ETag().equals(actualEntry.getS3ETag());
        });

        // Logging
        if (testObserver.errors().isEmpty()) {
            contextLogger.info("Test passed: UpsertModeledObject completed successfully.");
        } else {
            testObserver.errors().forEach(error -> contextLogger.error("Test failed: " + error.getMessage(), error));
        }
    }

    @Test
    public void testUpsertModeledObjectPutWithId() throws Exception {
        // Arrange
        String testKey = "upsertModeledData";

        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("id", "id_1")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        WriteResultEntry expectedEntry = new WriteResultEntry("id_1", "my-tag", "version_1");

        // Act
        TestObserver<WriteResult> testObserver = defaultTLS3ClientRx.upsert(S3TypeEnum.DYNAMIC, ESIndexTypeEnum.MUTABLE, testKey, jsonObject, null)
                .test();

        // Assert
        testObserver.awaitCount(1);
        testObserver.assertNoErrors();
        testObserver.assertValue(response -> {
            WriteResultEntry actualEntry = response.documents.get(0);
            return expectedEntry.getId().equals(actualEntry.getId()) &&
                    expectedEntry.getS3VersionId().equals(actualEntry.getS3VersionId()) &&
                    expectedEntry.getS3ETag().equals(actualEntry.getS3ETag());
        });

        // Logging
        if (testObserver.errors().isEmpty()) {
            contextLogger.info("Test passed: UpsertModeledObject completed successfully.");
        } else {
            testObserver.errors().forEach(error -> contextLogger.error("Test failed: " + error.getMessage(), error));
        }
    }

    @Test
    public void testUpsertModeledObjectError() throws Exception {
        // Arrange
        String testKey = "errorKey";

        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));
        Mockito.when(s3ClientRxUnderTest.upsertModeledObject(Mockito.any(), Mockito.anyString(), Mockito.any(), Mockito.any()))
                .thenReturn(Single.error(new Throwable("Forced Failure")));


        WriteResultEntry expectedEntry = new WriteResultEntry("id_1", "my-tag", "version_1");

        // Act
        TestObserver<WriteResult> testObserver = defaultTLS3ClientRx.upsert(S3TypeEnum.DYNAMIC, ESIndexTypeEnum.MUTABLE, testKey, jsonObject, null)
                .test();

        // Assert
        testObserver.awaitCount(1);
        testObserver.assertErrorMessage("Forced Failure");

        // Logging
        if (testObserver.errors().isEmpty()) {
            contextLogger.info("Test passed: UpsertModeledObject completed successfully.");
        } else {
            testObserver.errors().forEach(error -> contextLogger.error("Test failed: " + error.getMessage(), error));
        }

    }
}
