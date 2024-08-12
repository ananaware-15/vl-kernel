package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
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
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.client.RestClient;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SUBTYPE;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
ElasticsearchUtils.class, ElasticsearchClientRxImpl.class, SchemasRepo.class})
public class BaseElasticsearchClientTest {

    @Rule
    public final TestName name = new TestName();

    public static final String ELASTICSEARCH_DOCKER_IMAGE = "docker.elastic.co/elasticsearch/elasticsearch-oss:7.10.2";
    public static final String ELASTICSEARCH_USERNAME = "elastic";
    public static final String ELASTICSEARCH_PASSWORD = "changeme";
    private static final String defaultSolutionId = "defaultSolutionId";

    private static org.elasticsearch.client.RestHighLevelClient restHighLevelClient;
    private static io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient restHighLevelClientRx;
    private static ElasticsearchClientRxImpl defaultElasticsearchClientRx;
    private static ContextLogger contextLogger;
    private static final Vertx vertx = Vertx.vertx();
    private static ClientSchemaManager clientSchemaManager;
    private static WvAccessControls ownerWvAccessControlsMock;
    private static SolutionClient solutionClient;
    private static DnpContextRx dnpContextRx;
    private List<String> defaultData = List.of("/elasticsearch/data/dnpPlayer1.data.json",
            "/elasticsearch/data/dnpPlayer2.data.json",
            "/elasticsearch/data/dnpPlayer3.data.json");
    private List<String> defaultDocIds = List.of("dnpPlayer00001", "dnpPlayer00002", "dnpPlayer00003");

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
        ElasticsearchContainer container = new ElasticsearchContainer(ELASTICSEARCH_DOCKER_IMAGE);
        container.start();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new org.elasticsearch.client.RestHighLevelClient(RestClient.builder(
                HttpHost.create(container.getHttpHostAddress())));

        Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);

        String elasticsearchEndpoint = "http://" + container.getHttpHostAddress();

        // Create elasticsearch indices
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);

        clientSchemaManager = new ClientSchemaManager(SchemaType.ELASTICSEARCH);

        //create the module context
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);

        restHighLevelClientRx = io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient
                .create(vertx, RestClient.builder(
                        HttpHost.create(container.getHttpHostAddress())));

        // default setting for ES client, if need to test things like access control with different ownerId
        // or token membership, please create an ES client with different params
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        String appName = "ESClientAppRx-Tester";
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        String dataspace = "default";
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        String ownerId = "prometheus";
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        ownerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null),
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

        dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.solution()).thenReturn(solutionClient);

        defaultElasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                ownerWvAccessControlsMock,
                restHighLevelClientRx,
                restHighLevelClient,
                worldviewMetricRegistry,
                Mockito.mock(RedisClient.class),
                dnpContextRx,
                null));


        ElasticsearchClientRxImplTest.mockCustomizationFromRedis(defaultElasticsearchClientRx, clientSchemaManager);

        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext, contextLogger))
                .willReturn(Mockito.mock(AwsHub.class));
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        ClientFactory clientFactoryMock = new ElasticsearchClientFactory(contextLogger, DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext, vertx, ownerWvAccessControlsMock, Mockito.mock(RedisClient.class), solutionClient);

        var testMapping = getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, appName, contextLogger))
                .willReturn(testMapping);
        ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, testMapping);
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
                JsonObject.fromJson(schemaVersion1Payload).get().getMap()).blockingGet();

        try {
            elasticsearchValidationResult.getResult().get();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof BadRequestException);
            assertTrue(e.getCause().getMessage().contains("Invalid schemaVersion=1"));
        }
    }

    public static List<String> getTestElasticsearchMapping(ContextLogger contextLogger) {
        String filePath = "/elasticsearch/mappings";

        List<String> esMappings = new ArrayList<>();
        esMappings.add("{\"dynamic\": \"strict\"}");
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
                payloadJson.getString(SUBTYPE), false);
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
                payloadJson.getString(SUBTYPE), false);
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
    public void testDataLevelFieldsAreCorrectlyStrippedOff() {
        String requestPayload = ResourceUtils.loadResource("elasticsearch/data/dnpUser3.data.json");
        Set<String> storedFields = Set.of("dnpUser.username",
                "dnpUser.address.country",
                "dnpUser.hobbies.name");
        JsonObject payloadJson = JsonObject.fromJson(requestPayload).get();
        JsonObject strippedOffJson = BaseElasticsearchClient.stripOffAttributesFromPayload(payloadJson,
                storedFields,
                null,
                payloadJson.getString(SCHEMA_ID),
                payloadJson.getString(SUBTYPE), false);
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
        assertTrue(strippedOffJson.containsKey("dnpUser"));
        assertTrue(strippedOffJson.getJsonObject("dnpUser").containsKey("username"));
        assertEquals("testUserName", strippedOffJson.getJsonObject("dnpUser").getString("username"));
        assertNull(strippedOffJson.getJsonObject("dnpUser").getString("age"));
        assertTrue(strippedOffJson.getJsonObject("dnpUser").containsKey("address"));
        assertTrue(strippedOffJson.getJsonObject("dnpUser").getJsonObject("address").containsKey("country"));
        assertEquals("CA", strippedOffJson.getJsonObject("dnpUser")
                .getJsonObject("address").getString("country"));
        assertTrue(strippedOffJson.getJsonObject("dnpUser").getJsonObject("address").containsKey("state"));
        assertNull(strippedOffJson.getJsonObject("dnpUser")
                .getJsonObject("address").getString("state"));
        assertTrue(strippedOffJson.getJsonObject("dnpUser").containsKey("hobbies"));
        assertTrue(strippedOffJson.getJsonObject("dnpUser").getJsonArray("hobbies")
                .getJsonObject(0).containsKey("name"));
        assertEquals("ice skating", strippedOffJson.getJsonObject("dnpUser")
                .getJsonArray("hobbies")
                .getJsonObject(0).getString("name"));
        assertNull(strippedOffJson.getJsonObject("dnpUser")
                .getJsonArray("hobbies")
                .getJsonObject(0).getString("location"));
        assertNull(strippedOffJson.getJsonObject("dnpUser")
                .getJsonArray("hobbies")
                .getJsonObject(0).getString("tag"));
    }
}