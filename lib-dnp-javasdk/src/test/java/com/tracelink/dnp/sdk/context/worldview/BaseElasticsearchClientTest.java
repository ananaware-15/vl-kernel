package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchCustomizationCache;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.reflect.Whitebox;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.common.util.schema.ROTProperties;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.common.schema.Schema;
import io.reactivex.Single;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;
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
import org.opensearch.testcontainers.OpensearchContainer;
import org.testcontainers.utility.DockerImageName;
import java.util.Collections;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.HashSet;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SUBTYPE;
import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.powermock.api.mockito.PowerMockito.when;

@Ignore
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
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
ElasticsearchUtils.class, ElasticsearchClientRxImpl.class, SchemasRepo.class, SchemaUtils.class})
public class BaseElasticsearchClientTest {

    @Rule
    public final TestName name = new TestName();

    public static final String ELASTICSEARCH_DOCKER_IMAGE = "opensearchproject/opensearch:2.19.0";
    public static final String ELASTICSEARCH_USERNAME = "elastic";
    public static final String ELASTICSEARCH_PASSWORD = "changeme";
    private static final String defaultSolutionId = "defaultSolutionId";
    private static final String processNetworkId = "processNetworkId1";
    private static final String unAuthorizedPartnerNetworkId = "unAuthorizedPartnerNetworkId";
    private static final String authorizedPartnerNetworkId = "partnerNetworkNodeId3";
    private static org.opensearch.client.RestHighLevelClient restHighLevelClient;
    private static ElasticsearchClientRxImpl defaultElasticsearchClientRx;
    private static ElasticsearchClientRxImpl partnerElasticsearchClientRx;
    private static ElasticsearchClientRxImpl unAuthorizedPartnerElasticsearchClientRx;
    private static OpensearchContainer container;

    private static ContextLogger contextLogger;
    private static final Vertx vertx = Vertx.vertx();
    private static ClientSchemaManager clientSchemaManager;
    private static ClientSchemaManager vdbClientSchemaManager;
    private static WvAccessControls ownerWvAccessControlsMock;
    private static WvAccessControls partnerWvAccessControlsMock;
    private static WvAccessControls unAuthorizedPartnerWvAccessControlMock;
    private static SolutionClient solutionClient;
    private static DnpContextRxImpl dnpContextRx;
    private static EventHeaders eventHeaders;
    private static EventClientRx eventClientRxMock;
    private static TransportClientRx transportClientRxMock;
    private List<String> defaultData = List.of("/elasticsearch/data/dnpPlayer1.data.json",
            "/elasticsearch/data/dnpPlayer2.data.json",
            "/elasticsearch/data/dnpPlayer3.data.json");
    private List<String> defaultDocIds = List.of("dnpPlayer00001", "dnpPlayer00002", "dnpPlayer00003");

    //This variable apparently isn't used, instead add your schema entries to ElasticsearchClientRxImplTest#schemas
    public static List<String> schemas = List.of(
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpPlayer.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/additional_schemas/dnpPlayer.schemaVersion2.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpCity.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser.schema.json"),
            ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike.schema.json"));

    public static List<String> esMappings = List.of(
            ResourceUtils.loadResource("/elasticsearch/mappings/dnpSample.mapping.json"),
            ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json"),
            ResourceUtils.loadResource("/elasticsearch/mappings/dnpPlayer.mapping.json"),
            ResourceUtils.loadResource("/elasticsearch/mappings/dnpCity.mapping.json"),
            ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json"));

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        //If this test fails pulling the ELASTICSEARCH_DOCKER_IMAGE thats because the docker might not be running.
        //Starting the docker service will solve the problem.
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
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);

        clientSchemaManager = new ClientSchemaManager(SchemaType.ELASTICSEARCH);
        vdbClientSchemaManager = new ClientSchemaManager(SchemaType.VECTOR);

        //create the module context
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);

        RedisClient redisClient = Mockito.mock(RedisClient.class);
        TLRedisClient tlRedisClient = Mockito.mock(TLRedisClient.class);
        when(redisClient.init()).thenReturn(Single.just(tlRedisClient));

        // default setting for ES client, if need to test things like access control with different ownerId
        // or token membership, please create an ES client with different params
        eventHeaders = Mockito.mock(EventHeaders.class);
        String appName = "ESClientAppRx-Tester";
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(processNetworkId);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        String dataspace = "default";
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        String ownerId = "prometheus";
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        ownerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );
        partnerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(ownerId, appName, authorizedPartnerNetworkId, processNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );
        unAuthorizedPartnerWvAccessControlMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships(ownerId, appName, unAuthorizedPartnerNetworkId, processNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        TestUtils.setupMicrometerMetrics();

        // init metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ElasticsearchClientRxImpl.class, ModuleContext.builder().build());

        solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id())
                .thenReturn(defaultSolutionId);

        dnpContextRx = Mockito.mock(DnpContextRxImpl.class);
        Mockito.when(dnpContextRx.solution()).thenReturn(solutionClient);
        eventClientRxMock = Mockito.mock(EventClientRx.class);
        transportClientRxMock = Mockito.mock(TransportClientRx.class);
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRxMock);
        Mockito.when(transportClientRxMock.events()).thenReturn(eventClientRxMock);
        defaultElasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                vdbClientSchemaManager,
                ownerWvAccessControlsMock,
                restHighLevelClient,
                worldviewMetricRegistry,
                redisClient,
                dnpContextRx,
                null));
        unAuthorizedPartnerElasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                vdbClientSchemaManager,
                unAuthorizedPartnerWvAccessControlMock,
                restHighLevelClient,
                worldviewMetricRegistry,
                redisClient,
                dnpContextRx,
                null));
        partnerElasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                vdbClientSchemaManager,
                partnerWvAccessControlsMock,
                restHighLevelClient,
                worldviewMetricRegistry,
                redisClient,
                dnpContextRx,
                null));


        ElasticsearchClientRxImplTest.mockCustomizationFromRedis(defaultElasticsearchClientRx, clientSchemaManager);
        ElasticsearchClientRxImplTest.mockCustomizationFromRedis(unAuthorizedPartnerElasticsearchClientRx, clientSchemaManager);
        ElasticsearchClientRxImplTest.mockCustomizationFromRedis(partnerElasticsearchClientRx, clientSchemaManager);

        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext, contextLogger))
                .willReturn(Mockito.mock(AwsHub.class));
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        ClientFactory clientFactoryMock = new ElasticsearchClientFactory(contextLogger, DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext, vertx, ownerWvAccessControlsMock, redisClient, solutionClient);

        var testMapping = getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, appName, contextLogger))
                .willReturn(testMapping);
        ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, testMapping, false, false);
    }

    @AfterClass
    public static void after() {
        container.stop();
    }

    @Before
    public void setUp() throws Exception {
        PowerMockito.spy(SchemaUtils.class);

        ROTProperties mockRotProps = new ROTProperties();
        mockRotProps.setComplexRFTFields(List.of("/complexRft"));

        PowerMockito.doReturn(mockRotProps).when(SchemaUtils.class, "getROTProperties",
                anyString(),
                nullable(TLRedisClient.class),
                any(ContextLogger.class),
                nullable(String.class),
                any(TLROTSchemaInfoCache.class),
                anyString());
    }

    @Test
    public void testValidateWithValidDocuments_WithMultiplePartners() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer_withMultiplePartners.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();
        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());
        Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertNull(results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeId());
        Assert.assertEquals(Collections.emptySet(), results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeIds());
        Assert.assertEquals(false, results.get(Boolean.TRUE).get(0).currentStateExists());
        Assert.assertEquals(false, results.get(Boolean.TRUE).get(0).processNetworkIdExists());
    }

    @Test
    public void testValidateWithValidDocumentsWithPNIDAndPNNID_ForMultiplePartners() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2_withMultiplePartners.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();
        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());
        Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals("partnerNetworkNodeId1", results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeId());
        Assert.assertEquals(Set.of("partnerNetworkNodeId2", "partnerNetworkNodeId3"),
                results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeIds());
        Assert.assertEquals(false, results.get(Boolean.TRUE).get(0).currentStateExists());
        Assert.assertEquals(true, results.get(Boolean.TRUE).get(0).processNetworkIdExists());
    }

    @Test
    public void testValidateDocsAndAccessControlForCreateDocs_WithProcessNetwork_ForMultiplePartners() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2_withMultiplePartners.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();
        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = unAuthorizedPartnerElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals("partnerNetworkNodeId1", results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeId());
        Assert.assertEquals(Set.of("partnerNetworkNodeId2", "partnerNetworkNodeId3"),
                results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeIds());
        Assert.assertEquals(false, results.get(Boolean.TRUE).get(0).currentStateExists());
        Assert.assertEquals(true, results.get(Boolean.TRUE).get(0).processNetworkIdExists());

        var accessControlResult =
                unAuthorizedPartnerElasticsearchClientRx.
                        getCreateAccessControlValidationResult(results.get(Boolean.TRUE), Collections.emptyMap());

        assertEquals(accessControlResult.get(Boolean.FALSE).size(), 1);
        assertEquals(accessControlResult.get(Boolean.TRUE).size(), 0);
    }

    @Test
    public void testSuccessValidateDocsAndAccessControlForCreateDocs_WithProcessNetwork_ForMultiplePartners() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2_withMultiplePartners.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();
        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = partnerElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals("partnerNetworkNodeId1", results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeId());
        Assert.assertEquals(Set.of("partnerNetworkNodeId2", "partnerNetworkNodeId3"),
                results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeIds());
        Assert.assertEquals(false, results.get(Boolean.TRUE).get(0).currentStateExists());
        Assert.assertEquals(true, results.get(Boolean.TRUE).get(0).processNetworkIdExists());

        var accessControlResult =
                partnerElasticsearchClientRx.
                        getCreateAccessControlValidationResult(results.get(Boolean.TRUE), Collections.emptyMap());

        assertEquals(accessControlResult.get(Boolean.FALSE).size(), 0);
        assertEquals(accessControlResult.get(Boolean.TRUE).size(), 1);
    }

    @Test
    public void testValidateWithValidDocuments() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                    .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
            Assert.assertNull(results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeId());
            Assert.assertEquals(false, results.get(Boolean.TRUE).get(0).currentStateExists());
            Assert.assertEquals(false, results.get(Boolean.TRUE).get(0).processNetworkIdExists());
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testValidateWithValidDocumentsWithPNIDAndPNNID() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                    .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
            Assert.assertEquals("partnerNetworkNodeId1", results.get(Boolean.TRUE).get(0).getPartnerNetworkNodeId());
            Assert.assertEquals(false, results.get(Boolean.TRUE).get(0).currentStateExists());
            Assert.assertEquals(true, results.get(Boolean.TRUE).get(0).processNetworkIdExists());

        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testValidateWithValidCity() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCity.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        try {
            Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                    .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                    .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
            Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        } catch (Throwable t) {
            Assert.fail("Unexpected Exception thrown: " + t.toString());
        }
    }

    @Test
    public void testValidateWithBothGoodAndBad() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String badDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.bad.data.json");
        // JsonNode badData = Json.decodeValue(userDataStr, JsonNode.class).get();

        String goodDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.data.json");
        // JsonNode goodData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(goodDataStr);
        docs.add(badDataStr);

        Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(1, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateWithInvalidDocuments() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer.bad.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateDocumentWithMissingSchemaVersion() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.missing_schemaVersion.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));

        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
        try {
            results.get(Boolean.FALSE).get(0).getResult().get();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof NoSuchFieldException);
            assertTrue(e.getCause().getMessage().contains("schemaVersion"));
        }
    }

    @Test
    public void testValidateDocumentWithInvalidSchemaId() {
        System.out.println("***** " + name.getMethodName() + " *****");
        // load a user object from a local json file
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.invalid_schemaId.data.json");
        JsonNode userData = Json.decodeValue(userDataStr, JsonNode.class).get();

        //add it to our list of documents to be validated
        List<String> docs = new ArrayList<>();
        docs.add(userData.toString());

        Map<Boolean, List<ElasticsearchValidationResult>> results = defaultElasticsearchClientRx
                .validateDocs(docs, DocWriteRequest.OpType.INDEX).blockingGet()
                .stream().collect(Collectors.partitioningBy(r -> r.getResult().isSuccess()));
        Assert.assertEquals(0, results.get(Boolean.TRUE).size());
        Assert.assertEquals(1, results.get(Boolean.FALSE).size());
    }

    @Test
    public void testValidateContentWithOlderSchemaVersion() {

        String schemaVersion2Payload = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion2.data.json");
        String schemaVersion1Payload = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer4.schemaVersion1.data.json");

        ElasticsearchValidationResult elasticsearchValidationResult = defaultElasticsearchClientRx.validateContent(
                JsonObject.fromJson(schemaVersion2Payload).get().getMap(),
                JsonObject.fromJson(schemaVersion1Payload).get().getMap(),
                contextLogger, clientSchemaManager, ESIndexTypeEnum.MUTABLE).blockingGet();

        try {
            elasticsearchValidationResult.getResult().get();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof BadRequestException);
            assertTrue(e.getCause().getMessage().contains("Invalid schemaVersion=1"));
        }
    }

    public void testImmutabilityForPartnerNetworkNodeIds_Success() {

        String indexedPayload = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2_withMultiplePartners.data.json");
        String requestPayload = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2_withMultiplePartners_IncomingRequest.data.json");

        ElasticsearchValidationResult elasticsearchValidationResult = defaultElasticsearchClientRx.validateContent(
                JsonObject.fromJson(indexedPayload).get().getMap(),
                JsonObject.fromJson(requestPayload).get().getMap(),
                contextLogger, clientSchemaManager, ESIndexTypeEnum.MUTABLE).blockingGet();

        try {
            elasticsearchValidationResult.getResult().get();
        } catch (Exception e) {
            fail("The immutability check should not have failed");
        }
    }

    public void testImmutabilityForPartnerNetworkNodeIds_Failure() {

        String indexedPayload = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2_withMultiplePartners_IncomingRequest.data.json");
        String requestPayload = ResourceUtils.loadResource("/elasticsearch/data/dnpHike2_withMultiplePartners_IncomingRequest2.data.json");

        ElasticsearchValidationResult elasticsearchValidationResult = defaultElasticsearchClientRx.validateContent(
                JsonObject.fromJson(indexedPayload).get().getMap(),
                JsonObject.fromJson(requestPayload).get().getMap(),
                contextLogger, clientSchemaManager, ESIndexTypeEnum.MUTABLE).blockingGet();

        try {
            elasticsearchValidationResult.getResult().get();
            fail("The immutability check should have failed");
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof BadRequestException
                    && e
                    .getMessage()
                    .contains("Values in the field fkPartnerNetworkNodeIds once "
                            + "set cannot be removed in a subsequent request"));
        }
    }

    public static List<String> getTestElasticsearchMapping(ContextLogger contextLogger) {
        String filePath = "/elasticsearch/mappings";

        List<String> esMappings = new ArrayList<>();
        var mappingsFromFiles = ElasticsearchUtils.loadFilesInDirectory(filePath, contextLogger)
                .map(pairList -> pairList
                        .stream()
                        .map(Pair::getRight)
                        .collect(Collectors.toList())
                ).getOrElseGet(ex -> {
                    contextLogger.error("Exception thrown when loading Elasticsearch mapping", ex);
                    throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings");
                });
        esMappings.addAll(mappingsFromFiles);
        return esMappings;
    }

    public static List<String> getTestVDBMapping(ContextLogger contextLogger) {
        String filePath = "/elasticsearch/vdbMappings";

        List<String> vdbMappings = new ArrayList<>();
        var mappingsFromFiles = ElasticsearchUtils.loadFilesInDirectory(filePath, contextLogger)
                .map(pairList -> pairList
                        .stream()
                        .map(Pair::getRight)
                        .collect(Collectors.toList())
                ).getOrElseGet(ex -> {
                    contextLogger.error("Exception thrown when loading Elasticsearch mapping", ex);
                    throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings");
                });
        vdbMappings.addAll(mappingsFromFiles);
        return vdbMappings;
    }
    @Test
    public void testGetFieldTypeScenario1(){
        PowerMockito.mockStatic(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        Mockito.when(SchemasRepo.getInstance(any(),any()))
                .thenReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsForApp(any(String.class))).thenReturn(esMappings);
        String absoluteFieldPath = "tlqe:dnpHike.name.translations.language";
        Assert.assertTrue(defaultElasticsearchClientRx.isImmediateParentFieldNested(absoluteFieldPath));
    }

    @Test
    public void testGetFieldTypeScenario2(){
        PowerMockito.mockStatic(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        Mockito.when(SchemasRepo.getInstance(any(),any()))
                .thenReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsForApp(any(String.class))).thenReturn(esMappings);
        String absoluteFieldPath = "tlqe:dnpSample.name.local";
        Assert.assertTrue(defaultElasticsearchClientRx.isImmediateParentFieldNested(absoluteFieldPath));
    }

    @Test
    public void testGetFieldTypeScenario3(){
        PowerMockito.mockStatic(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        Mockito.when(SchemasRepo.getInstance(any(),any()))
                .thenReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsForApp(any(String.class))).thenReturn(esMappings);
        String absoluteFieldPath = "tlqe:dnpSample.xyz.local.abc.language";
        Assert.assertTrue(defaultElasticsearchClientRx.isImmediateParentFieldNested(absoluteFieldPath));
    }

    @Test
    public void testGetFieldTypeScenario4(){
        PowerMockito.mockStatic(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        Mockito.when(SchemasRepo.getInstance(any(),any()))
                .thenReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsForApp(any(String.class))).thenReturn(esMappings);
        Assert.assertTrue(defaultElasticsearchClientRx.isImmediateParentFieldNested("tlqe:dnpSample.name.local"));
        Assert.assertTrue(defaultElasticsearchClientRx.isImmediateParentFieldNested("tlqe:dnpSample.name.value"));
    }

    @Test
    public void testGetFieldTypeWithFieldHavingNoType(){
        PowerMockito.mockStatic(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        Mockito.when(SchemasRepo.getInstance(any(),any()))
                .thenReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsForApp(any(String.class))).thenReturn(esMappings);
        String absoluteFieldPath = "tlqe:dnpHike.notes.height.conversion";
        Assert.assertFalse(defaultElasticsearchClientRx.isImmediateParentFieldNested(absoluteFieldPath));
    }

    @Test
    public void testTopLevelFieldsAreNotStrippedOff() {
        String requestPayload = ResourceUtils.loadResource("elasticsearch/data/dnpUser2.data.json");
        Set<String> storedFields = Set.of("dnpUser.username", "dnpUser.high-school", "dnpUser.age", "dnpUser.college",
                "dnpUser.address.country", "dnpUser.address.state", "dnpUser.address.city", "dnpUser.hobbies.name", "dnpUser.hobbies.location");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient.stripOffAttributesFromPayload(payloadJson,
                storedFields,
                null,
                payloadJson.getString(SCHEMA_ID),
                payloadJson.getString(SUBTYPE), false, contextLogger);
        contextLogger.debug(strippedOffJson.toString());

        //Verify Top Level Fields.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
    }

    @Test
    public void testTopLevelTypeDefFieldsAreNotStrippedOff() {
        String requestPayload = ResourceUtils.loadResource("elasticsearch/data/dnpUser3.data.json");
        Set<String> storedFields = Set.of("dnpUser.username", "dnpUser.high-school", "dnpUser.age", "dnpUser.college",
                "dnpUser.address.country", "dnpUser.address.state", "dnpUser.address.city", "dnpUser.hobbies.name", "dnpUser.hobbies.location");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient.stripOffAttributesFromPayload(payloadJson,
                storedFields,
                null,
                payloadJson.getString(SCHEMA_ID),
                payloadJson.getString(SUBTYPE), false, contextLogger);
        contextLogger.debug(strippedOffJson.toString());

        //Verify TypeDef
        assertTrue(strippedOffJson.containsKey("transactionDetails"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("processStatus"));
        assertEquals("23", strippedOffJson.getJsonObject("transactionDetails").getString("processStatus"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("pausedMessageProcessingId"));
        assertEquals("testID", strippedOffJson.getJsonObject("transactionDetails").getString("pausedMessageProcessingId"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("messageService"));
        assertEquals("testMessageService", strippedOffJson.getJsonObject("transactionDetails").getString("messageService"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("baseTransitionPostAction"));
        assertEquals("testAction", strippedOffJson.getJsonObject("transactionDetails").getString("baseTransitionPostAction"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("baseTransitionPostAction"));
        assertEquals("testPostAction", strippedOffJson.getJsonObject("transactionDetails")
                .getString("customTransitionPostAction"));

        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
    }

    @Test
    public void testBaseDataLevelFieldsAreCorrectlyStrippedOff() {
        String requestPayload = ResourceUtils.loadResource("elasticsearch/data/dnpUser3.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUser.username",
                "tlqe:dnpUser.address.country",
                "tlqe:dnpUser.hobbies.name");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient.stripOffAttributesFromPayload(payloadJson,
                storedFields,
                null,
                payloadJson.getString(SCHEMA_ID),
                payloadJson.getString(SUBTYPE), false, contextLogger);
        contextLogger.debug(strippedOffJson.toString());

        //Verify TypeDef
        assertTrue(strippedOffJson.containsKey("transactionDetails"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("processStatus"));
        assertEquals("23", strippedOffJson.getJsonObject("transactionDetails").getString("processStatus"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("pausedMessageProcessingId"));
        assertEquals("testID", strippedOffJson.getJsonObject("transactionDetails").getString("pausedMessageProcessingId"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("messageService"));
        assertEquals("testMessageService", strippedOffJson.getJsonObject("transactionDetails").getString("messageService"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("baseTransitionPostAction"));
        assertEquals("testAction", strippedOffJson.getJsonObject("transactionDetails").getString("baseTransitionPostAction"));
        assertTrue(strippedOffJson.getJsonObject("transactionDetails").containsKey("baseTransitionPostAction"));
        assertEquals("testPostAction", strippedOffJson.getJsonObject("transactionDetails")
                .getString("customTransitionPostAction"));

        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUser"));
        assertTrue(strippedOffJson.getJsonObject("tlqe:dnpUser").containsKey("username"));
        assertEquals("testUserName", strippedOffJson.getJsonObject("tlqe:dnpUser").getString("username"));
        assertFalse(strippedOffJson.getJsonObject("tlqe:dnpUser").containsKey("age"));
        assertTrue(strippedOffJson.getJsonObject("tlqe:dnpUser").containsKey("address"));
        assertTrue(strippedOffJson.getJsonObject("tlqe:dnpUser").getJsonObject("address").containsKey("country"));
        assertEquals("CA", strippedOffJson.getJsonObject("tlqe:dnpUser")
                .getJsonObject("address").getString("country"));
        assertFalse(strippedOffJson.getJsonObject("tlqe:dnpUser")
                .getJsonObject("address").containsKey("state"));
        assertTrue(strippedOffJson.getJsonObject("tlqe:dnpUser").containsKey("hobbies"));
        assertTrue(strippedOffJson.getJsonObject("tlqe:dnpUser").getJsonArray("hobbies")
                .getJsonObject(0).containsKey("name"));
        assertEquals("ice skating", strippedOffJson.getJsonObject("tlqe:dnpUser")
                .getJsonArray("hobbies")
                .getJsonObject(0).getString("name"));
        assertFalse(strippedOffJson.getJsonObject("tlqe:dnpUser")
                .getJsonArray("hobbies")
                .getJsonObject(0).containsKey("location"));
        assertFalse(strippedOffJson.getJsonObject("tlqe:dnpUser")
                .getJsonArray("hobbies")
                .getJsonObject(0).containsKey("tag"));
    }


    @Test
    public void testDataLevelCustomAttributeAreCorrectlyStrippedOffWhenProviderNameSet() {
        String requestPayload =
                ResourceUtils.loadResource("elasticsearch/data/dnpUserSubType_ext_TLID_subTypeANested.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUserWithNestedType.ext_TLID_subTypeANested#ext_TLID_CustAttr");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient.stripOffAttributesFromPayload(payloadJson,
                storedFields,
                null,
                payloadJson.getString(SCHEMA_ID),
                payloadJson.getString(SUBTYPE), true, contextLogger);
        contextLogger.debug(strippedOffJson.toString());

        //Verify top level fields are retained.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUserWithNestedType"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
        assertTrue(strippedOffJson.containsKey("subType"));

        assertNotNull(strippedOffJson.getString("appName"));
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType"));
        assertNotNull(strippedOffJson.getString("dataspace"));
        assertNotNull(strippedOffJson.getString("ownerId"));
        assertNotNull(strippedOffJson.getString("id"));
        assertNotNull(strippedOffJson.getString("schemaId"));
        assertNotNull(strippedOffJson.getInteger("dataVersion"));
        assertNotNull(strippedOffJson.getInteger("schemaVersion"));
        assertNotNull(strippedOffJson.getString("objectType"));
        assertNotNull(strippedOffJson.getString("subType"));


        //Verify data level 1 custom attribute are retained correctly with their value.
        assertTrue(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("ext_TLID_subTypeANested#ext_TLID_CustAttr"));
        assertEquals("cust", strippedOffJson
                .getJsonObject("tlqe:dnpUserWithNestedType")
                .getString("ext_TLID_subTypeANested#ext_TLID_CustAttr"));

        //Verify data level 1 custom attribute are nullified correctly.
        //The custom attribute key should be part of payload:
        assertFalse(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("ext_TLID_additionalCustomAttr"));
    }

    @Test
    public void testStandardTypeDefCustomAttributeAreCorrectlyStrippedOffWhenProviderNameSet() {
        String requestPayload =
                ResourceUtils.loadResource("elasticsearch/data/dnpUserSubType_ext_TLID_subTypeANested.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUserWithNestedType.ext_TLID_subTypeANested#ext_TLID_CustAttr",
                "tlqe:dnpUserWithNestedType.phones.lines.ext_TLID_subTypeANested#ext_TLID_Phone",
                "tlqe:dnpUserWithNestedType.phones.lines.lineType");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient.stripOffAttributesFromPayload(payloadJson,
                storedFields,
                null,
                payloadJson.getString(SCHEMA_ID),
                payloadJson.getString(SUBTYPE),
                true, contextLogger);

        //Verify top level fields are retained.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUserWithNestedType"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
        assertTrue(strippedOffJson.containsKey("subType"));

        assertNotNull(strippedOffJson.getString("appName"));
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType"));
        assertNotNull(strippedOffJson.getString("dataspace"));
        assertNotNull(strippedOffJson.getString("ownerId"));
        assertNotNull(strippedOffJson.getString("id"));
        assertNotNull(strippedOffJson.getString("schemaId"));
        assertNotNull(strippedOffJson.getInteger("dataVersion"));
        assertNotNull(strippedOffJson.getInteger("schemaVersion"));
        assertNotNull(strippedOffJson.getString("objectType"));
        assertNotNull(strippedOffJson.getString("subType"));


        //Verify data level 1 custom attribute are retained correctly with their value.
        assertTrue(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("ext_TLID_subTypeANested#ext_TLID_CustAttr"));
        assertEquals("cust", strippedOffJson
                .getJsonObject("tlqe:dnpUserWithNestedType").getString("ext_TLID_subTypeANested#ext_TLID_CustAttr"));
        //Verify data level 1 custom attribute are nullified correctly.
        //The custom attribute key should not be part of payload:
        assertFalse(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("ext_TLID_additionalCustomAttr"));


        //Testing Array Element 0:
        //Custom attribute from standard type def is enhanced.
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("phones").getJsonObject(0)
                .getJsonArray("lines").getJsonObject(0)
                .getString("ext_TLID_subTypeANested#ext_TLID_Phone"));
        //Custom attribute from custom type def retains its value.
        assertEquals("phone1", strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("phones").getJsonObject(0)
                .getJsonArray("lines").getJsonObject(0)
                .getString("ext_TLID_subTypeANested#ext_TLID_Phone"));


        //Testing Array Element 1:
        //Custom attribute from standard type def is enhanced.
        assertNotNull("phone2", strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("phones").getJsonObject(0)
                .getJsonArray("lines").getJsonObject(1)
                .getString("ext_TLID_subTypeANested#ext_TLID_Phone"));
        //Custom attribute from standard type def retains its value.
        assertEquals("phone2", strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("phones").getJsonObject(0)
                .getJsonArray("lines").getJsonObject(1)
                .getString("ext_TLID_subTypeANested#ext_TLID_Phone"));


        //Ensure the other custom attribtue in standard type def not part of the stored fields is stripped off.
        assertFalse("Custom attribute ext_TLID_Line not part of the stored fields is not enhanced",
                strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("phones").getJsonObject(0).getJsonArray("lines").getJsonObject(1)
                .containsKey("ext_TLID_subTypeANested#ext_TLID_Line"));
        assertFalse("Custom attribute ext_TLID_Line not part of the stored fields is present in payload "
                        + "without the subtype prefix enhancement/substitution",
                strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("phones").getJsonObject(0).getJsonArray("lines").getJsonObject(1)
                .containsKey("ext_TLID_Line"));



        //Ensure that standard feilds from standard type def exist in the payload
        assertTrue("Standard attribute lineType is part of phones.lines",
                strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                        .getJsonArray("phones")
                        .getJsonObject(0)
                        .getJsonArray("lines")
                        .getJsonObject(0)
                        .containsKey("lineType"));
        //Ensure that standard feilds from standard type def are retain their value
        assertEquals("a",
                strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                        .getJsonArray("phones")
                        .getJsonObject(0)
                        .getJsonArray("lines")
                        .getJsonObject(0)
                        .getString("lineType"));



        //Ensure that standard fields not part of standard type def are removed from original payload.
        assertFalse("Standard attribute lineValue is not part of phones.lines",
                strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                        .getJsonArray("phones")
                        .getJsonObject(0)
                        .getJsonArray("lines")
                        .getJsonObject(0)
                        .containsKey("lineValue"));
    }


    @Test
    public void testCustomTypeDefCustomAttributeAreCorrectlyStrippedOffWhenProviderNameSet() {
        String requestPayload =
                ResourceUtils.loadResource("elasticsearch/data/dnpUserSubType_ext_TLID_subTypeANested.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUserWithNestedType.ext_TLID_subTypeANested#ext_TLID_CustAttr",
                "tlqe:dnpUserWithNestedType.ext_TLID_membershipDetails.ext_TLID_subTypeANested#tlqeS3OrderMemberShipEndDate",
                "tlqe:dnpUserWithNestedType.ext_TLID_membershipDetails.ext_TLID_subTypeANested#ext_TLID_membershipType");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient
                .stripOffAttributesFromPayload(payloadJson,
                storedFields,
                null,
                payloadJson.getString(SCHEMA_ID),
                payloadJson.getString(SUBTYPE), true, contextLogger);


        //Verify top level fields are retained.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUserWithNestedType"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
        assertTrue(strippedOffJson.containsKey("subType"));

        assertNotNull(strippedOffJson.getString("appName"));
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType"));
        assertNotNull(strippedOffJson.getString("dataspace"));
        assertNotNull(strippedOffJson.getString("ownerId"));
        assertNotNull(strippedOffJson.getString("id"));
        assertNotNull(strippedOffJson.getString("schemaId"));
        assertNotNull(strippedOffJson.getInteger("dataVersion"));
        assertNotNull(strippedOffJson.getInteger("schemaVersion"));
        assertNotNull(strippedOffJson.getString("objectType"));
        assertNotNull(strippedOffJson.getString("subType"));


        //Prechecks:
        assertTrue(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("ext_TLID_membershipDetails"));



        //Verify standard attribute from custom type def is enhanced with the subtype name
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("ext_TLID_membershipDetails").getJsonObject(0)
                .getString("ext_TLID_subTypeANested#tlqeS3OrderMemberShipEndDate"));
        //Finally standard custom attribute value from custom type def is retained
        assertEquals("start", strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("ext_TLID_membershipDetails").getJsonObject(0)
                .getString("ext_TLID_subTypeANested#tlqeS3OrderMemberShipEndDate"));



        //Verify custom attribute from custom type def is enhanced with the subtype name
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("ext_TLID_membershipDetails").getJsonObject(0)
                .getString("ext_TLID_subTypeANested#ext_TLID_membershipType"));
        //Finally verify custom attribute value from custom type def is retained
        assertEquals("type1", strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .getJsonArray("ext_TLID_membershipDetails").getJsonObject(0)
                .getString("ext_TLID_subTypeANested#ext_TLID_membershipType"));



        //Field sent in payload not part of the stored fields should not be enhanced.
        assertFalse("Custom attribute tlqeS3OrderMemberShipStartDate not part of the stored fields is not enhanced",
                strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                        .getJsonArray("ext_TLID_membershipDetails")
                        .getJsonObject(0)
                        .containsKey("ext_TLID_subTypeANested#tlqeS3OrderMemberShipStartDate"));
        //Existing field sent in payload should not exist
        assertFalse("Custom attribute ext_TLID_Line not part of the stored fields is not present in payload ",
                strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                        .getJsonArray("ext_TLID_membershipDetails")
                        .getJsonObject(0)
                        .containsKey("tlqeS3OrderMemberShipStartDate"));
    }

    @Test
    public void testCustomTypeDefArray_parentTypeDefIsStrippedOffWhenAllItsChildrenAreEmpty() {
        String requestPayload =
                ResourceUtils.loadResource("elasticsearch/data/dnpUserSubType_ext_TLID_subTypeANested.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUserWithNestedType.ext_TLID_subTypeANested#ext_TLID_CustAttr");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient
                .stripOffAttributesFromPayload(payloadJson,
                        storedFields,
                        null,
                        payloadJson.getString(SCHEMA_ID),
                        payloadJson.getString(SUBTYPE), true, contextLogger);


        //Verify top level fields are retained.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUserWithNestedType"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
        assertTrue(strippedOffJson.containsKey("subType"));

        assertNotNull(strippedOffJson.getString("appName"));
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType"));
        assertNotNull(strippedOffJson.getString("dataspace"));
        assertNotNull(strippedOffJson.getString("ownerId"));
        assertNotNull(strippedOffJson.getString("id"));
        assertNotNull(strippedOffJson.getString("schemaId"));
        assertNotNull(strippedOffJson.getInteger("dataVersion"));
        assertNotNull(strippedOffJson.getInteger("schemaVersion"));
        assertNotNull(strippedOffJson.getString("objectType"));
        assertNotNull(strippedOffJson.getString("subType"));

        assertTrue(!strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("ext_TLID_membershipDetails"));
    }

    @Test
    public void testStandardTypeDefArray_parentTypeDefIsStrippedOffWhenAllItsChildrenAreEmpty() {
        String requestPayload =
                ResourceUtils.loadResource("elasticsearch/data/dnpUserSubType_ext_TLID_subTypeANested.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUserWithNestedType.ext_TLID_subTypeANested#ext_TLID_CustAttr");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient
                .stripOffAttributesFromPayload(payloadJson,
                        storedFields,
                        null,
                        payloadJson.getString(SCHEMA_ID),
                        payloadJson.getString(SUBTYPE), true, contextLogger);


        //Verify top level fields are retained.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUserWithNestedType"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
        assertTrue(strippedOffJson.containsKey("subType"));

        assertNotNull(strippedOffJson.getString("appName"));
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType"));
        assertNotNull(strippedOffJson.getString("dataspace"));
        assertNotNull(strippedOffJson.getString("ownerId"));
        assertNotNull(strippedOffJson.getString("id"));
        assertNotNull(strippedOffJson.getString("schemaId"));
        assertNotNull(strippedOffJson.getInteger("dataVersion"));
        assertNotNull(strippedOffJson.getInteger("schemaVersion"));
        assertNotNull(strippedOffJson.getString("objectType"));
        assertNotNull(strippedOffJson.getString("subType"));

        assertTrue(!strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("phones"));
    }

    @Test
    public void testStandardTypeDefArray_parentTypeDefIsNotStrippedOffWhenOnlyOneOfItsManyChildrenAreEmpty() {
        String requestPayload =
                ResourceUtils.loadResource("elasticsearch/data/dnpUserSubType_ext_TLID_subTypeANested.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUserWithNestedType.ext_TLID_subTypeANested#ext_TLID_CustAttr",
                "tlqe:dnpUserWithNestedType.phones.lines.ext_TLID_subTypeANested#ext_TLID_Phone",
                "tlqe:dnpUserWithNestedType.phones.lines.lineType");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient.stripOffAttributesFromPayload(payloadJson,
                storedFields,
                null,
                payloadJson.getString(SCHEMA_ID),
                payloadJson.getString(SUBTYPE),
                true, contextLogger);

        //Verify top level fields are retained.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUserWithNestedType"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
        assertTrue(strippedOffJson.containsKey("subType"));

        assertNotNull(strippedOffJson.getString("appName"));
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType"));
        assertNotNull(strippedOffJson.getString("dataspace"));
        assertNotNull(strippedOffJson.getString("ownerId"));
        assertNotNull(strippedOffJson.getString("id"));
        assertNotNull(strippedOffJson.getString("schemaId"));
        assertNotNull(strippedOffJson.getInteger("dataVersion"));
        assertNotNull(strippedOffJson.getInteger("schemaVersion"));
        assertNotNull(strippedOffJson.getString("objectType"));
        assertNotNull(strippedOffJson.getString("subType"));

        //phones should be present because its second child would be empty, but first child should be non empty - so it should be retained.
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("phones"));

    }



    @Test
    public void testCustomTypeDefNonArray_parentTypeDefIsStrippedOffWhenAllItsChildrenAreEmpty() {
        String requestPayload =
                ResourceUtils.loadResource("elasticsearch/data/dnpUserSubType_ext_TLID_subTypeANested.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUserWithNestedType.ext_TLID_subTypeANested#ext_TLID_CustAttr");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient
                .stripOffAttributesFromPayload(payloadJson,
                        storedFields,
                        null,
                        payloadJson.getString(SCHEMA_ID),
                        payloadJson.getString(SUBTYPE), true, contextLogger);


        //Verify top level fields are retained.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUserWithNestedType"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
        assertTrue(strippedOffJson.containsKey("subType"));

        assertNotNull(strippedOffJson.getString("appName"));
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType"));
        assertNotNull(strippedOffJson.getString("dataspace"));
        assertNotNull(strippedOffJson.getString("ownerId"));
        assertNotNull(strippedOffJson.getString("id"));
        assertNotNull(strippedOffJson.getString("schemaId"));
        assertNotNull(strippedOffJson.getInteger("dataVersion"));
        assertNotNull(strippedOffJson.getInteger("schemaVersion"));
        assertNotNull(strippedOffJson.getString("objectType"));
        assertNotNull(strippedOffJson.getString("subType"));

        assertTrue(!strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("ext_TLID_membershipDetailsNonArray"));
    }

    @Test
    public void testStandardTypeDefNonArray_parentTypeDefIsStrippedOffWhenAllItsChildrenAreEmpty() {
        String requestPayload =
                ResourceUtils.loadResource("elasticsearch/data/dnpUserSubType_ext_TLID_subTypeANested.data.json");
        Set<String> storedFields = Set.of("tlqe:dnpUserWithNestedType.ext_TLID_subTypeANested#ext_TLID_CustAttr");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient
                .stripOffAttributesFromPayload(payloadJson,
                        storedFields,
                        null,
                        payloadJson.getString(SCHEMA_ID),
                        payloadJson.getString(SUBTYPE), true, contextLogger);


        //Verify top level fields are retained.
        assertTrue(strippedOffJson.containsKey("appName"));
        assertTrue(strippedOffJson.containsKey("tlqe:dnpUserWithNestedType"));
        assertTrue(strippedOffJson.containsKey("dataspace"));
        assertTrue(strippedOffJson.containsKey("ownerId"));
        assertTrue(strippedOffJson.containsKey("id"));
        assertTrue(strippedOffJson.containsKey("schemaId"));
        assertTrue(strippedOffJson.containsKey("dataVersion"));
        assertTrue(strippedOffJson.containsKey("schemaVersion"));
        assertTrue(strippedOffJson.containsKey("objectType"));
        assertTrue(strippedOffJson.containsKey("subType"));

        assertNotNull(strippedOffJson.getString("appName"));
        assertNotNull(strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType"));
        assertNotNull(strippedOffJson.getString("dataspace"));
        assertNotNull(strippedOffJson.getString("ownerId"));
        assertNotNull(strippedOffJson.getString("id"));
        assertNotNull(strippedOffJson.getString("schemaId"));
        assertNotNull(strippedOffJson.getInteger("dataVersion"));
        assertNotNull(strippedOffJson.getInteger("schemaVersion"));
        assertNotNull(strippedOffJson.getString("objectType"));
        assertNotNull(strippedOffJson.getString("subType"));

        assertTrue(!strippedOffJson.getJsonObject("tlqe:dnpUserWithNestedType")
                .containsKey("address"));
    }

    public ElasticsearchClientRxImpl setUpElasticSearchClient(EventHeaders eventHeaders) throws Exception {
        String schemaId = "dnp:nonPBOPickList";
        ClientSchemaManager mockClientSchemaManager = PowerMockito.mock(ClientSchemaManager.class);
        Schema schema = PowerMockito.mock(Schema.class);
        when(mockClientSchemaManager.getSchema(schemaId)).thenReturn(schema);
        String dataNodeStr = ResourceUtils.loadResource("/elasticsearch/dataNode/dnp.nonPBOPickList.schema.json");
        JsonNode dataNode = Json.decodeValue(dataNodeStr, JsonNode.class).get();
        when(schema.getDataNode()).thenReturn(dataNode);
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ElasticsearchClientRxImpl.class, ModuleContext.builder().build());

        return PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                mockClientSchemaManager,
                mockClientSchemaManager,
                partnerWvAccessControlsMock,
                restHighLevelClient,
                worldviewMetricRegistry,
                Mockito.mock(RedisClient.class),
                dnpContextRx,
                null));
    }

    @Test
    public void testInjectSubTypeAccessControlBusinessObjectEmpty() throws Exception {
        String schemaId = "dnp:nonPBOPickList";
        Mockito.when(eventHeaders.businessObject()).thenReturn("");
        ElasticsearchClientRxImpl elasticsearchClientRx = setUpElasticSearchClient(eventHeaders);
        String acl = elasticsearchClientRx.injectAccessControl(schemaId, clientSchemaManager);
        assertTrue(acl.contains(" AND ownerId:\"prometheus\""));
        assertFalse(acl.contains(" AND subType:\""));
    }

    @Test
    public void testInjectSubTypeAccessControlBusinessWithColon() throws Exception {
        Mockito.when(eventHeaders.businessObject()).thenReturn("dpn:ext_subType");
        String schemaId = "dnp:nonPBOPickList";
        ElasticsearchClientRxImpl elasticsearchClientRx = setUpElasticSearchClient(eventHeaders);
        String acl = elasticsearchClientRx.injectAccessControl(schemaId, clientSchemaManager);
        assertTrue(acl.contains(" AND ownerId:\"prometheus\""));
        assertTrue(acl.contains(" AND subType:\"ext_subType\""));
    }

    @Test
    public void testInjectSubTypeAccessControlBusinessWithOutColon() throws Exception {
        Mockito.when(eventHeaders.businessObject()).thenReturn("ext_subType");
        String schemaId = "dnp:nonPBOPickList";
        ElasticsearchClientRxImpl elasticsearchClientRx = setUpElasticSearchClient(eventHeaders);
        String acl = elasticsearchClientRx.injectAccessControl(schemaId, clientSchemaManager);
        assertTrue(acl.contains(" AND ownerId:\"prometheus\""));
        assertTrue(acl.contains(" AND subType:\"ext_subType\""));
    }


    /**
     * Tests successful validation of payload against ES mapping when schema node is missing.
     * Verifies that the missing schema node is automatically added as an empty JsonObject.
     */
    @Test
    public void testValidatePayloadAgainstESMapping_Success() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Load test data
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        JsonObject userData = JsonObject.fromJson(userDataStr).get();
        String schemaId = userData.getString("schemaId");

        // Remove schema node to test the addition logic
        userData.remove(schemaId);
        assertFalse("Schema node should be removed for testing", userData.containsKey(schemaId));

        RestHighLevelClient mockRestHighLevelClient = Mockito.mock(RestHighLevelClient.class);
        DnpContextRx mockDnpContextRx = Mockito.mock(DnpContextRx.class);

        // Mock ElasticsearchUtils.getElasticsearchCustomizationCacheEntry
        ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry mockCacheEntry =
                Mockito.mock(ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry.class);
        ElasticsearchCustomizationCache.ElasticSearchCacheEntry mockMappingCacheEntry =
                Mockito.mock(ElasticsearchCustomizationCache.ElasticSearchCacheEntry.class);

        // Create mock stored fields set
        Set<Pair<String, Boolean>> mockMappingFieldsSet = new HashSet<>();
        mockMappingFieldsSet.add(Pair.of(schemaId + ".testField", true));

        Mockito.when(mockMappingCacheEntry.getMappingFieldsSet()).thenReturn(mockMappingFieldsSet);
        Mockito.when(mockCacheEntry.getCacheEntry()).thenReturn(mockMappingCacheEntry);
        Mockito.when(mockCacheEntry.isProviderNameSetForSubtype()).thenReturn(false);

        PowerMockito.mockStatic(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchCustomizationCacheEntry(
                        anyString(), // application
                        anyString(), // baseSchemaId
                        anyInt(),    // schemaVersion
                        isNull(),    // subTypeName
                        anyString(), // solutionId
                        any(ContextLogger.class),
                        isNull(),
                        any(ESIndexTypeEnum.class),
                        any(RestHighLevelClient.class),
                        any(DnpContextRx.class),
                        any(ClientSchemaManager.class)))
                .willReturn(Maybe.just(mockCacheEntry));

        // Execute the method under test
        Single<String> result = defaultElasticsearchClientRx.validatePayloadAgainstESMapping(
                userData.toString(),
                ESIndexTypeEnum.MUTABLE,
                ESApiVersionEnum.V2,
                mockRestHighLevelClient,
                mockDnpContextRx,
                mockCacheEntry
        );

        // Verify the result
        String validatedPayload = result.blockingGet();
        assertNotNull("Validated payload should not be null", validatedPayload);

        JsonObject resultJson = JsonObject.fromJson(validatedPayload).get();
        assertTrue("Schema node should be added", resultJson.containsKey(schemaId));
        assertNotNull("Schema node should not be null", resultJson.getJsonObject(schemaId));

        // Verify that the schema node is an empty JsonObject as expected
        assertTrue("Schema node should be empty JsonObject",
                resultJson.getJsonObject(schemaId).isEmpty());
    }

    /**
     * Tests that existing schema node data is preserved during ES mapping validation.
     * Verifies that pre-existing schema node fields and values remain intact after validation.
     */
    @Test
    public void testValidatePayloadAgainstESMapping_PreservesExistingSchemaNode() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        // Load test data with existing schema node
        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        JsonObject userData = JsonObject.fromJson(userDataStr).get();
        String schemaId = userData.getString("schemaId");

        // Add existing schema node with data
        JsonObject existingSchemaNode = new JsonObject().put("existingField", "existingValue");
        userData.put(schemaId, existingSchemaNode);
        assertTrue("Schema node should exist", userData.containsKey(schemaId));

        // Mock dependencies
        RestHighLevelClient mockRestHighLevelClient = Mockito.mock(RestHighLevelClient.class);
        DnpContextRx mockDnpContextRx = Mockito.mock(DnpContextRx.class);

        // Mock ElasticsearchUtils.getElasticsearchCustomizationCacheEntry
        ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry mockCacheEntry =
                Mockito.mock(ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry.class);
        ElasticsearchCustomizationCache.ElasticSearchCacheEntry mockMappingCacheEntry =
                Mockito.mock(ElasticsearchCustomizationCache.ElasticSearchCacheEntry.class);

        Set<Pair<String, Boolean>> mockMappingFieldsSet = new HashSet<>();
        mockMappingFieldsSet.add(Pair.of(schemaId + ".existingField", true));

        Mockito.when(mockMappingCacheEntry.getMappingFieldsSet()).thenReturn(mockMappingFieldsSet);
        Mockito.when(mockCacheEntry.getCacheEntry()).thenReturn(mockMappingCacheEntry);
        Mockito.when(mockCacheEntry.isProviderNameSetForSubtype()).thenReturn(false);

        PowerMockito.mockStatic(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchCustomizationCacheEntry(
                        anyString(), // application
                        anyString(), // baseSchemaId
                        anyInt(),    // schemaVersion
                        isNull(),    // subTypeName
                        anyString(), // solutionId
                        any(ContextLogger.class),
                        isNull(),
                        any(ESIndexTypeEnum.class),
                        any(RestHighLevelClient.class),
                        any(DnpContextRx.class),
                        any(ClientSchemaManager.class)))
                .willReturn(Maybe.just(mockCacheEntry));

        // Execute the method
        Single<String> result = defaultElasticsearchClientRx.validatePayloadAgainstESMapping(
                userData.toString(),
                ESIndexTypeEnum.MUTABLE,
                ESApiVersionEnum.V2,
                mockRestHighLevelClient,
                mockDnpContextRx,
                mockCacheEntry
        );

        // Verify existing schema node is preserved
        String validatedPayload = result.blockingGet();
        JsonObject resultJson = JsonObject.fromJson(validatedPayload).get();
        assertTrue("Schema node should still exist", resultJson.containsKey(schemaId));
        JsonObject resultSchemaNode = resultJson.getJsonObject(schemaId);
        assertNotNull("Schema node should not be null", resultSchemaNode);
        assertEquals("Existing field should be preserved", "existingValue",
                resultSchemaNode.getString("existingField"));
    }


    /**
     * Tests validation failure when ES mapping has no stored fields configured.
     * Verifies that SchemaValidationException is thrown when stored mapping fields set is empty.
     */
    @Test
    public void testValidatePayloadAgainstESMapping_EmptyStoredFieldsSet() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        String userDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");
        JsonObject userData = JsonObject.fromJson(userDataStr).get();

        // Mock dependencies
        RestHighLevelClient mockRestHighLevelClient = Mockito.mock(RestHighLevelClient.class);
        DnpContextRx mockDnpContextRx = Mockito.mock(DnpContextRx.class);

        // Mock cache entry with empty stored fields
        ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry mockCacheEntry =
                Mockito.mock(ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry.class);
        ElasticsearchCustomizationCache.ElasticSearchCacheEntry mockMappingCacheEntry =
                Mockito.mock(ElasticsearchCustomizationCache.ElasticSearchCacheEntry.class);

        // Empty stored fields set
        Set<Pair<String, Boolean>> emptyMappingFieldsSet = new HashSet<>();
        Mockito.when(mockMappingCacheEntry.getMappingFieldsSet()).thenReturn(emptyMappingFieldsSet);
        Mockito.when(mockCacheEntry.getCacheEntry()).thenReturn(mockMappingCacheEntry);

        PowerMockito.mockStatic(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchCustomizationCacheEntry(
                        anyString(), // application
                        anyString(), // baseSchemaId
                        anyInt(),    // schemaVersion
                        isNull(),    // subTypeName
                        anyString(), // solutionId
                        any(ContextLogger.class),
                        isNull(),
                        any(ESIndexTypeEnum.class),
                        any(RestHighLevelClient.class),
                        any(DnpContextRx.class),
                        any(ClientSchemaManager.class)))
                .willReturn(Maybe.just(mockCacheEntry));

        // Execute and expect SchemaValidationException
        Single<String> result = defaultElasticsearchClientRx.validatePayloadAgainstESMapping(
                userData.toString(),
                ESIndexTypeEnum.MUTABLE,
                ESApiVersionEnum.V2,
                mockRestHighLevelClient,
                mockDnpContextRx,
                mockCacheEntry
        );

        // Verify exception is thrown
        result.test()
                .assertError(SchemaValidationException.class)
                .assertError(throwable -> throwable.getMessage()
                        .contains("The ES Mapping for the object you are attempting to index is incorrectly set or "
                                + "none of store attributes are set to true. No data in the payload will be stored."));
    }
    @Test
    public void testInjectPartnerNetworkNodeId_EmptyPartnerNetworkNodeIdFromHeaders() {
        String schemaId = "test:schema";
        JsonNode propertiesNode = createPropertiesNodeWithBothFields();

        DnpHeaderData mockDnpHeaderData = Mockito.mock(DnpHeaderData.class);
        Mockito.when(mockDnpHeaderData.getPartnerNetworkNodeId()).thenReturn("");
        Whitebox.setInternalState(defaultElasticsearchClientRx, "dnpHeaderData", mockDnpHeaderData);
        String result = Whitebox.invokeMethod(defaultElasticsearchClientRx, "injectPartnerNetworkNodeId",
                schemaId, Optional.of(propertiesNode));
        assertEquals("", result);
    }

    @Test
    public void testInjectPartnerNetworkNodeId_NullPartnerNetworkNodeIdFromHeaders() {
        String schemaId = "test:schema";
        JsonNode propertiesNode = createPropertiesNodeWithBothFields();

        DnpHeaderData mockDnpHeaderData = Mockito.mock(DnpHeaderData.class);
        Mockito.when(mockDnpHeaderData.getPartnerNetworkNodeId()).thenReturn(null);

        Whitebox.setInternalState(defaultElasticsearchClientRx, "dnpHeaderData", mockDnpHeaderData);
        String result = Whitebox.invokeMethod(defaultElasticsearchClientRx, "injectPartnerNetworkNodeId",
                schemaId, Optional.of(propertiesNode));
        assertEquals("", result);
    }

    @Test
    public void testInjectPartnerNetworkNodeId_EmptyPropertiesNodeFromHeaders() {
        String schemaId = "test:schema";
        DnpHeaderData mockDnpHeaderData = Mockito.mock(DnpHeaderData.class);
        Mockito.when(mockDnpHeaderData.getPartnerNetworkNodeId()).thenReturn("partner123");

        Whitebox.setInternalState(defaultElasticsearchClientRx, "dnpHeaderData", mockDnpHeaderData);
        String result = Whitebox.invokeMethod(defaultElasticsearchClientRx, "injectPartnerNetworkNodeId",
                schemaId, Optional.empty());

        assertEquals("", result);
    }

    @Test
    public void testInjectPartnerNetworkNodeId_OnlyPartnerNetworkNodeIdFromHeadersField() {
        String schemaId = "test:schema";
        JsonNode propertiesNode = createPropertiesNodeWithPartnerNetworkNodeIdOnly();
        DnpHeaderData mockDnpHeaderData = Mockito.mock(DnpHeaderData.class);
        Mockito.when(mockDnpHeaderData.getPartnerNetworkNodeId()).thenReturn("partner123-partner12");
        Whitebox.setInternalState(defaultElasticsearchClientRx, "dnpHeaderData", mockDnpHeaderData);

        String result = Whitebox.invokeMethod(defaultElasticsearchClientRx, "injectPartnerNetworkNodeId",
                schemaId, Optional.of(propertiesNode));
        String expected = " AND test\\:schema.partnerNetworkNodeId:\"partner123-partner12\" ";
        assertEquals(expected, result);
    }

    @Test
    public void testInjectPartnerNetworkNodeId_OnlyPartnerNetworkNodeIdsFieldFromHeaders() {
        String schemaId = "test:schema";
        JsonNode propertiesNode = createPropertiesNodeWithPartnerNetworkNodeIdsOnly();
        DnpHeaderData mockDnpHeaderData = Mockito.mock(DnpHeaderData.class);
        Mockito.when(mockDnpHeaderData.getPartnerNetworkNodeId()).thenReturn("partner123-partner12");

        Whitebox.setInternalState(defaultElasticsearchClientRx, "dnpHeaderData", mockDnpHeaderData);
        String result = Whitebox.invokeMethod(defaultElasticsearchClientRx, "injectPartnerNetworkNodeId",
                schemaId, Optional.of(propertiesNode));
        String expected = " AND test\\:schema.partnerNetworkNodeIds:\"partner123-partner12\" ";
        assertEquals(expected, result);
    }

    @Test
    public void testInjectPartnerNetworkNodeId_FromHeaders_BothFields() {
        String schemaId = "test:schema";
        JsonNode propertiesNode = createPropertiesNodeWithBothFields();
        DnpHeaderData mockDnpHeaderData = Mockito.mock(DnpHeaderData.class);
        Mockito.when(mockDnpHeaderData.getPartnerNetworkNodeId()).thenReturn("partner123-partner12");
        Whitebox.setInternalState(defaultElasticsearchClientRx, "dnpHeaderData", mockDnpHeaderData);

        String result = Whitebox.invokeMethod(defaultElasticsearchClientRx, "injectPartnerNetworkNodeId",
                schemaId, Optional.of(propertiesNode));

        String expected = " AND ( test\\:schema.partnerNetworkNodeId:\"partner123-partner12\" OR test\\:schema.partnerNetworkNodeIds:\"partner123-partner12\" ) ";
        assertEquals(expected, result);
    }

    @Test
    public void testInjectPartnerNetworkNodeId_FromHeaders_NoRelevantFields() {
        String schemaId = "test:schema";
        JsonNode propertiesNode = createPropertiesNodeWithNoRelevantFields();
        DnpHeaderData mockDnpHeaderData = Mockito.mock(DnpHeaderData.class);
        Mockito.when(mockDnpHeaderData.getPartnerNetworkNodeId()).thenReturn("partner123");

        Whitebox.setInternalState(defaultElasticsearchClientRx, "dnpHeaderData", mockDnpHeaderData);
        String result = Whitebox.invokeMethod(defaultElasticsearchClientRx, "injectPartnerNetworkNodeId",
                schemaId, Optional.of(propertiesNode));

        assertEquals("", result);
    }

    /**
     * Helper method to create a mock JsonNode with only partnerNetworkNodeId field
     */
    private JsonNode createPropertiesNodeWithPartnerNetworkNodeIdOnly() {
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode propertiesNode = mapper.createObjectNode();

        ObjectNode partnerNodeIdField = mapper.createObjectNode();
        partnerNodeIdField.put("type", "string");
        propertiesNode.set("partnerNetworkNodeId", partnerNodeIdField);

        return propertiesNode;
    }

    /**
     * Helper method to create a mock JsonNode with only partnerNetworkNodeIds field
     */
    private JsonNode createPropertiesNodeWithPartnerNetworkNodeIdsOnly() {
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode propertiesNode = mapper.createObjectNode();

        ObjectNode partnerNodeIdsField = mapper.createObjectNode();
        partnerNodeIdsField.put("type", "array");
        propertiesNode.set("partnerNetworkNodeIds", partnerNodeIdsField);

        return propertiesNode;
    }

    /**
     * Helper method to create a mock JsonNode with no relevant fields
     */
    private JsonNode createPropertiesNodeWithNoRelevantFields() {
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode propertiesNode = mapper.createObjectNode();

        ObjectNode someOtherField = mapper.createObjectNode();
        someOtherField.put("type", "string");
        propertiesNode.set("someOtherField", someOtherField);

        return propertiesNode;
    }

    private JsonNode createPropertiesNodeWithBothFields() {
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode propertiesNode = mapper.createObjectNode();

        ObjectNode partnerNodeIdField = mapper.createObjectNode();
        partnerNodeIdField.put("type", "string");
        propertiesNode.set("partnerNetworkNodeId", partnerNodeIdField);

        ObjectNode partnerNodeIdsField = mapper.createObjectNode();
        partnerNodeIdsField.put("type", "array");
        propertiesNode.set("partnerNetworkNodeIds", partnerNodeIdsField);

        return propertiesNode;
    }
}