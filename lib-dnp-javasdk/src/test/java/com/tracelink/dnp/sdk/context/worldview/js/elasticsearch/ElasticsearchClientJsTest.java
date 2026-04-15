package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchCoreClientFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.common.util.schema.ROTProperties;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentMatchers;
import org.mockito.BDDMockito;
import org.mockito.Mockito;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.client.RestClient;
import org.opensearch.client.RequestOptions;
import org.opensearch.testcontainers.OpensearchContainer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_DOCKER_IMAGE;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_PASSWORD;
import static com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClientTest.ELASTICSEARCH_USERNAME;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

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
@PrepareForTest({AwsHub.class, ElasticsearchCoreClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class,
ElasticsearchClientFactory.class, ElasticsearchUtils.class, ElasticsearchClientRxImpl.class, SchemaUtils.class,
SchemasRepo.class})
public class ElasticsearchClientJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/worldview/elasticsearch/elasticsearchClientTest.js";
    private static final String dnpPlayerPayload = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer1.data.json");
    private static final String dnpPlayerPayloadContainsFieldWithNoMapping = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer1.field_with_no_mapping.data.json");
    private static final String dnpPlayer2Payload = ResourceUtils.loadResource("/elasticsearch/data/dnpPlayer2.data.json");
    private static final String dnpUserPayload = ResourceUtils.loadResource("/elasticsearch/data/dnpUser1.data.json");

    private static org.opensearch.client.RestHighLevelClient restHighLevelClient;
    private static final Vertx vertx = Vertx.vertx();
    private static OpensearchContainer container;
    private static String dnpPlayerPayloadKey;
    private static String dnpPlayer2PayloadKey;
    private static String dnpUserPayloadKey;

    private static WorldviewMetricRegistry worldviewMetricRegistry;
    private static ClientSchemaManager clientSchemaManager;
    private static ClientSchemaManager vdbClientSchemaManager;
    private static DnpContextRx dnpContextRx;
    private static SolutionClient solutionClient;
    private static final String appName = "ESClientAppJs-Tester";
    private static final String dataspace = "default";
    private static final String ownerId = "prometheus";
    private static final String compartmentPrefix = ownerId + "_" + appName + "_" + dataspace + "_";
    private static final String defaultSolutionId = "defaultSolutionId";

    private JsTestEntity jsEntity;
    private JsTestEntity jsEntity2;
    private static AwsHub awsHub;

    public ElasticsearchClientJsTest() {
        super(scriptLocation);
    }

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ElasticsearchClientJsTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        JsonObject dnpPlayerInput = JsonObject.fromJson(dnpPlayerPayload).get();
        String dnpPlayerSchemaId = dnpPlayerInput.getString("schemaId");
        String dnpPlayerId = dnpPlayerInput.getString("id");
        dnpPlayerPayloadKey = compartmentPrefix + dnpPlayerSchemaId + BaseElasticsearchClient.DOC_ID_SEPARATOR + dnpPlayerId;

        JsonObject dnpPlayer2Input = JsonObject.fromJson(dnpPlayer2Payload).get();
        String dnpPlayer2SchemaId = dnpPlayer2Input.getString("schemaId");
        String dnpPlayer2Id = dnpPlayer2Input.getString("id");
        dnpPlayer2PayloadKey = compartmentPrefix + dnpPlayer2SchemaId + BaseElasticsearchClient.DOC_ID_SEPARATOR + dnpPlayer2Id;

        JsonObject dnpUserInput = JsonObject.fromJson(dnpUserPayload).get();
        String dnpUserSchemaId = dnpUserInput.getString("schemaId");
        String dnpUserId = dnpUserInput.getString("id");
        dnpUserPayloadKey = compartmentPrefix + dnpUserSchemaId + BaseElasticsearchClient.DOC_ID_SEPARATOR + dnpUserId;

        container = new OpensearchContainer(DockerImageName.parse(ELASTICSEARCH_DOCKER_IMAGE));
        container.start();
        String elasticsearchEndpoint = container.getHttpHostAddress();

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(ELASTICSEARCH_USERNAME, ELASTICSEARCH_PASSWORD));

        restHighLevelClient = new org.opensearch.client.RestHighLevelClient(RestClient.builder(
                HttpHost.create(elasticsearchEndpoint)));

        Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);

        // Create elasticsearch indices
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE, elasticsearchEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);

        //create the module context
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        ContextLogger contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);

        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);

        PowerMockito.mockStatic(AwsHub.class);
        awsHub = Mockito.mock(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertx, moduleContext, contextLogger))
                .willReturn(awsHub);
        PowerMockito.mockStatic(AwsClientConfigRegistry.class);
        BDDMockito.given(AwsClientConfigRegistry.getConfig(contextLogger, moduleContext))
                .willReturn(Mockito.mock(AwsClientConfiguration.class));

        var testMapping = BaseElasticsearchClientTest.getTestElasticsearchMapping(contextLogger);
        PowerMockito.spy(ElasticsearchUtils.class);
        BDDMockito.given(ElasticsearchUtils.getElasticsearchMapping(vertx, appName, contextLogger))
                .willReturn(testMapping);
        ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, contextLogger, testMapping, false, false);
        refreshMutableIndex();
    }

    @AfterClass
    public static void afterClassCleanup() {
        if (container != null) {
            container.stop();
        }
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        PowerMockito.spy(SchemaUtils.class);
        ROTProperties mockRotProps = new ROTProperties();
        mockRotProps.setComplexRFTFields(List.of("/complexRft"));
        PowerMockito.doReturn(mockRotProps).when(SchemaUtils.class, "getROTProperties",
                ArgumentMatchers.anyString(),
                ArgumentMatchers.nullable(TLRedisClient.class),
                ArgumentMatchers.any(ContextLogger.class),
                ArgumentMatchers.nullable(String.class),
                ArgumentMatchers.any(TLROTSchemaInfoCache.class),
                ArgumentMatchers.anyString());

        clientSchemaManager = PowerMockito.spy(new ClientSchemaManager(SchemaType.ELASTICSEARCH));
        PowerMockito.doReturn(Try.success(null))
                .when(clientSchemaManager)
                .rotCheckAndValidateData(ArgumentMatchers.nullable(Schema.class),
                        ArgumentMatchers.nullable(com.fasterxml.jackson.databind.JsonNode.class),
                        ArgumentMatchers.anyBoolean(),
                        ArgumentMatchers.nullable(String.class),
                        ArgumentMatchers.nullable(String.class),
                        ArgumentMatchers.nullable(String.class),
                        ArgumentMatchers.nullable(String.class),
                        ArgumentMatchers.anyBoolean());
        ElasticsearchClientRxImplTest.loadClientSchemaManager(clientSchemaManager);
        vdbClientSchemaManager = new ClientSchemaManager(SchemaType.VECTOR);

        //create the module context
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class); //ModuleContext.fromConfig(vertxJsonObject);
        ContextLogger contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        PowerMockito.spy(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        BDDMockito.given(SchemasRepo.getInstance(ArgumentMatchers.nullable(Vertx.class), ArgumentMatchers.any()))
                .willReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getESMappingsForApp(Mockito.anyString())).thenReturn(BaseElasticsearchClientTest.esMappings);
        Mockito.when(mockedSchemaRepo.getESMappingsWithSchemaInfo(Mockito.anyString())).thenReturn(List.of(
                Triple.of("dnpPlayer", 1, ResourceUtils.loadResource("/elasticsearch/mappings/dnpPlayer.mapping.json")),
                Triple.of("tlqe:dnpUser", 1, ResourceUtils.loadResource("/elasticsearch/mappings/dnpUser.mapping.json"))
        ));

        // need to mock the registry since for js the parent class is mocking DefaultMeterRegistry,
        // resulting in NPE
        MeterRegistry registry = new SimpleMeterRegistry();
        Timer timer = registry.timer("dummyTimer", "key1", "value1");
        Counter counter = registry.counter("dummyCounter", "key1", "value1");

        worldviewMetricRegistry = Mockito.mock(WorldviewMetricRegistry.class);
        Mockito.when(worldviewMetricRegistry.getTimer(Mockito.any())).thenReturn(timer);
        Mockito.when(worldviewMetricRegistry.getSuccessTimer(Mockito.any())).thenReturn(timer);
        Mockito.when(worldviewMetricRegistry.getFailureTimer(Mockito.any())).thenReturn(timer);
        Mockito.when(worldviewMetricRegistry.getFailureTimer(Mockito.any(), Mockito.any())).thenReturn(timer);
        Mockito.when(worldviewMetricRegistry.getCounter(Mockito.any())).thenReturn(counter);
        Mockito.when(worldviewMetricRegistry.getSuccessCounter(Mockito.any())).thenReturn(counter);
        Mockito.when(worldviewMetricRegistry.getFailureCounter(Mockito.any())).thenReturn(counter);
        Mockito.when(worldviewMetricRegistry.getFailureCounter(Mockito.any(), Mockito.any())).thenReturn(counter);

        solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id())
                .thenReturn(defaultSolutionId);

        dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.solution()).thenReturn(solutionClient);
        TransportClientRx transportClientRxMock = Mockito.mock(TransportClientRx.class);
        Mockito.when(transportClientRxMock.events()).thenReturn(Mockito.mock(EventClientRx.class));
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRxMock);

        RedisClient redisClient = Mockito.mock(RedisClient.class);
        Mockito.when(redisClient.init()).thenReturn(Single.just(Mockito.mock(TLRedisClient.class)));

        ElasticsearchClientRxImpl elasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                clientSchemaManager,
                vdbClientSchemaManager,
                wvAccessControlsMock,
                restHighLevelClient,
                worldviewMetricRegistry,
                redisClient,
                dnpContextRx,
                null));

        ElasticsearchClientRxImplTest.mockCustomizationFromRedis(elasticsearchClientRx, clientSchemaManager);
        PowerMockito.when(elasticsearchClientRx, "initialize", ArgumentMatchers.any()).thenReturn(Completable.complete());

        WorldviewClientRx worldviewClientRx = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldviewClientRx.elasticsearch()).thenReturn(elasticsearchClientRx);

        DnpContextRx contextSpy = Mockito.spy(dnpContext);
        PowerMockito.when(contextSpy.solution()).thenReturn(solutionClient);
        PowerMockito.when(contextSpy.worldview()).thenReturn(worldviewClientRx);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));
        jsEntity2 = createEntity(new DnpContextJs(contextSpy, moduleContext));

        PowerMockito.mockStatic(ElasticsearchCoreClientFactory.class);
        BDDMockito.given(ElasticsearchCoreClientFactory.getElasticsearchEndpoint(Mockito.any(AwsClientConfiguration.class)))
                .willReturn("http://" + container.getHttpHostAddress());
    }

    @Test
    public void indexAndUpdateAndGetAndDeleteTest() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));
                })
                .blockingGet();

        String updateEvent = createEvent(List.of(
                Pair.of("type", "update"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload))));
        jsEntity.asyncExecute(updateEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));
                })
                .test().awaitDone(3, TimeUnit.SECONDS);

        String getEvent = createEvent(List.of(
                Pair.of("type", "get"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("keys", Lists.newArrayList(dnpPlayerPayloadKey))));

        jsEntity.asyncExecute(getEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("queryDocId"));
                    assertEquals(true, result.get("found"));
                })
                .blockingGet();

        String deleteEvent = createEvent(List.of(
                Pair.of("type", "delete"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("keys", Lists.newArrayList(dnpPlayerPayloadKey))));
        jsEntity.asyncExecute(deleteEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals("DELETED", result.get("responseResult"));
                })
                .blockingGet();
    }

    @Test
    @Ignore("Strict dynamic mapping is disabled; indexing docs containing fields with no ES mapping is allowed. Will be addressed by TL-104601.")
    public void indexDocContainsFieldWithNoMapping() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayloadContainsFieldWithNoMapping))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals("BAD_REQUEST", result.get("failureRestStatus"));
                    assertThat(result.get("failureMessage").toString(), containsString("strict_dynamic_mapping_exception"));
                })
                .blockingGet();
    }


    @Test
    public void updateNonExistingDocumentTest() {
        String updateEvent = createEvent(List.of(
                Pair.of("type", "update"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload))));
        jsEntity.asyncExecute(updateEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals("NOT_FOUND", result.get("failureRestStatus"));
                    assertThat(result.get("failureMessage").toString(), containsString("document_missing_exception"));
                })
                .blockingGet();
        deleteDoc(dnpPlayerPayloadKey);

    }

    @Test
    public void createTest() {
        String event = createEvent(List.of(
                Pair.of("type", "create"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload))));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));
                })
                .blockingGet();
        deleteDoc(dnpPlayerPayloadKey);
    }

    @Test
    public void createExistingDocumentTest() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpUserPayload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpUserPayloadKey, result.get("firstDocId"));
                })
                .blockingGet();

        String event = createEvent(List.of(
                Pair.of("type", "create"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpUserPayload))));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals("CONFLICT", result.get("failureRestStatus"));
                    assertThat(result.get("failureMessage").toString(), containsString("document already exists"));
                })
                .blockingGet();
        deleteDoc(dnpUserPayloadKey);
    }

    @Test
    public void getNonExistingDocumentTest() {
        String nonExistingDocId = compartmentPrefix + "dummyDocId_001";
        String getEvent = createEvent(List.of(
                Pair.of("type", "get"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("keys", Lists.newArrayList(nonExistingDocId))));

        jsEntity.asyncExecute(getEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(new ArrayList<>(),
                            JsonObject.fromJson((String) result.get("good")).get()
                                    .getMap().get("jsMultiGetItemResponses"));

                })
                .blockingGet();
    }

    @Test
    public void deleteNonExistingDocumentTest() {
        String event = createEvent(List.of(
                Pair.of("type", "delete"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("keys", Lists.newArrayList(dnpPlayerPayloadKey))));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertTrue(Set.of("NOT_FOUND", "DELETED").contains(result.get("responseResult")));
                })
                .blockingGet();
    }

    @Test
    public void indexAndSearchTest() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));

                })
                .blockingGet();
        refreshMutableIndex();

        String event = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", createQueryObject("dnpPlayer",
                        "Carlos"))));
        jsEntity2.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(1, result.get("totalHits"));
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));
                })
                .blockingGet();
        deleteDoc(dnpPlayerPayloadKey);
    }

    @Test
    public void indexAndSearchWithIncludeFieldsTest() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));

                })
                .test();
        refreshMutableIndex();

        String event = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", createQueryObjectWithSourceFiltering("dnpPlayer",
                        "Carlos",
                        new String[]{"dnpPlayer.age", "dnpPlayer.firstName"},
                        new String[]{}))));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(1, result.get("totalHits"));
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));
                    assertEquals("Carlos", result.get("firstDnpPlayerFirstName"));
                    assertEquals(44, result.get("firstDnpPlayerAge"));
                    assertNull(result.get("firstDnpPlayerLastName"));
                })
                .blockingGet();
        deleteDoc(dnpPlayerPayloadKey);
    }

    @Test
    public void indexAndSearchWithExcludeFieldsTest() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));

                })
                .blockingGet();
        refreshMutableIndex();

        String event = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", createQueryObjectWithSourceFiltering("dnpPlayer",
                        "Carlos",
                        new String[]{},
                        new String[]{"dnpPlayer.age", "dnpPlayer.firstName"}))));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(1, result.get("totalHits"));
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));
                    assertEquals("Moya", result.get("firstDnpPlayerLastName"));
                    assertNull(result.get("firstDnpPlayerAge"));
                    assertNull(result.get("firstDnpPlayerFirstName"));
                })
                .blockingGet();
        deleteDoc(dnpPlayerPayloadKey);
    }

    @Test
    public void indexAndSearchNestedQueryTest() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpUserPayload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpUserPayloadKey, result.get("firstDocId"));

                })
                .blockingGet();
        refreshMutableIndex();

        String event = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", createQueryObjectWithNestedQuery(
                        "tlqe:dnpUser",
                        "john",
                        Map.of("tlqe:dnpUser.hobbies", "basketball",
                                "tlqe:dnpUser.hobbies.organization", "NBA")))));
        jsEntity2.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(1, result.get("totalHits"));
                    assertEquals(dnpUserPayloadKey, result.get("firstDocId"));
                })
                .blockingGet();
        deleteDoc(dnpUserPayloadKey);
    }

    @Test(expected = RuntimeException.class)
    public void indexAndSearchNestedQueryWithInvalidPathTest() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpUserPayload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpUserPayloadKey, result.get("firstDocId"));
                })
                .blockingGet();
        refreshMutableIndex();

        String event = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", createQueryObjectWithNestedQuery(
                        "tlqe:dnpUser",
                        "john",
                        Map.of("tlqe:dnpUser.hobbies", "basketball",
                                "tlqe:dnpUser.hobbies.organization.name", "NBA")))));

        jsEntity2.asyncExecute(event)
                .doOnError(ex -> {
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), is("Elasticsearch exception [type=search_phase_execution_exception, reason=all shards failed]"));
                    assertThat(ex.getStackTrace().length, is(greaterThan(0)));
                    assertThat(ex, instanceOf(BadRequestException.class));
                })
                .blockingGet();
        deleteDoc(dnpUserPayloadKey);
    }


    @Test
    public void indexAndSearchWithOptionalParamsTest() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload, dnpPlayer2Payload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));

                })
                .blockingGet();
        refreshMutableIndex();

        String event = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", createQueryObjectWithOptionalParams("dnpPlayer",
                        "Somerville OR Carlos",
                        "{\"aggs\": {\"avg_age\":{\"avg\":{\"field\":\"dnpPlayer.age\"}}}}",
                        "{\"sort\":[{\"dnpPlayer.age\":{\"order\":\"desc\"}}]}",
                        Map.of(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true,
                                QueryStringParamKey.BOOST, 1.2f,
                                QueryStringParamKey.DEFAULT_OPERATOR, "OR",
                                QueryStringParamKey.FIELDS, Map.of("dnpPlayer.firstName", 1.0f,
                                        "dnpPlayer.address.city", 1.0f)),
                        0,
                        20,
                        null))));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals("41.0", result.get("avgAge"));
                    assertEquals(44, result.get("firstDnpPlayerAge"));
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));
                })
                .blockingGet();
        deleteDoc(dnpPlayerPayloadKey);
        deleteDoc(dnpPlayer2PayloadKey);
    }

    @Test
    public void paginatedSearchWithSearchAfterTest(){
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload, dnpPlayer2Payload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));

                })
                .blockingGet();
        refreshMutableIndex();

        String searchPageOneEvent = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", createQueryObjectWithOptionalParams("dnpPlayer",
                        "Somerville OR Carlos",
                        "{\"aggs\": {\"avg_age\":{\"avg\":{\"field\":\"dnpPlayer.age\"}}}}",
                        "{\"sort\":[{\"dnpPlayer.age\":{\"order\":\"desc\"}}]}",
                        Collections.emptyMap(),
                        0,
                        1,
                        null))));
        jsEntity2.asyncExecute(searchPageOneEvent)
                .doOnSuccess(pageOneResp -> {
                    assertThat(pageOneResp, is(not(emptyOrNullString())));
                    var pageOneResult = respToMap(pageOneResp);
                    assertEquals("41.0", pageOneResult.get("avgAge"));
                    assertEquals(44, pageOneResult.get("firstDnpPlayerAge"));
                    assertEquals(dnpPlayerPayloadKey, pageOneResult.get("firstDocId"));
                    assertEquals(List.of(44, "prometheus_ESClientAppJs-Tester_default_dnpPlayer_00001"),
                            pageOneResult.get("firstDnpPlayerSortValues"));
                    var sortValues = ((List<Object>)pageOneResult.get("firstDnpPlayerSortValues")).toArray();
                    String searchPageTwoEvent = createEvent(List.of(
                            Pair.of("type", "search"),
                            Pair.of("indexType", "MUTABLE"),
                            Pair.of("queryObject", createQueryObjectWithOptionalParams("dnpPlayer",
                                    "Somerville OR Carlos",
                                    "{\"aggs\": {\"avg_age\":{\"avg\":{\"field\":\"dnpPlayer.age\"}}}}",
                                    "{\"sort\":[{\"dnpPlayer.age\":{\"order\":\"desc\"}}]}",
                                    Collections.emptyMap(),
                                    0,
                                    1,
                                    sortValues))));
                    jsEntity2.asyncExecute(searchPageTwoEvent)
                            .doOnSuccess(pageTwoResp -> {
                                assertThat(pageTwoResp, is(not(emptyOrNullString())));
                                var pageTwoResult = respToMap(pageTwoResp);
                                assertEquals("41.0", pageTwoResult.get("avgAge"));
                                assertEquals(38, pageTwoResult.get("firstDnpPlayerAge"));
                                assertEquals(dnpPlayer2PayloadKey, pageTwoResult.get("firstDocId"));
                            }).blockingGet();
                }).blockingGet();
        deleteDoc(dnpPlayerPayloadKey);
        deleteDoc(dnpPlayer2PayloadKey);
    }

    @Test
    public void indexAndSearchWithTermAggregation() {
        String indexEvent = createEvent(List.of(
                Pair.of("type", "index"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("payload", Lists.newArrayList(dnpPlayerPayload, dnpPlayer2Payload))));
        jsEntity.asyncExecute(indexEvent)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));

                })
                .blockingGet();
        refreshMutableIndex();

        String event = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", createQueryObjectWithOptionalParams("dnpPlayer",
                        "Somerville OR Carlos",
                        "{\"aggs\":{\"country\":{\"terms\":{\"field\":\"dnpPlayer.address.country.keyword\",\"size\": 3}}}}",
                        "{\"sort\":[{\"dnpPlayer.age\":{\"order\":\"desc\"}}]}",
                        Map.of(QueryStringParamKey.ALLOW_LEADING_WILDCARD, true,
                                QueryStringParamKey.BOOST, 1.2f,
                                QueryStringParamKey.DEFAULT_OPERATOR, "OR",
                                QueryStringParamKey.FIELDS, Map.of("dnpPlayer.firstName", 1.0f,
                                        "dnpPlayer.address.city", 1.0f)),
                        0, 20, null))));
        jsEntity2.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertEquals("US", result.get("country"));
                    assertEquals(44, result.get("firstDnpPlayerAge"));
                    assertEquals(dnpPlayerPayloadKey, result.get("firstDocId"));
                })
                .blockingGet();
        deleteDoc(dnpPlayerPayloadKey);
        deleteDoc(dnpPlayer2PayloadKey);
    }

    @Test(expected = RuntimeException.class)
    public void searchWithNoQueriesTest() {
        String event = createEvent(List.of(
                Pair.of("type", "search"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("queryObject", new JsQueryObject()
                .withSchemaId("dnpUser"))));
        jsEntity.asyncExecute(event)
                .doOnError(ex -> {
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), is("Either or both of nestedQueries and queryStringQuery need to be specified"));
                    assertThat(ex.getStackTrace().length, is(greaterThan(0)));
                    assertThat(ex, instanceOf(BadRequestException.class));
                })
                .blockingGet();
    }

    private void deleteDoc(String dnpKey) {
        String deleteEvent = createEvent(List.of(
                Pair.of("type", "delete"),
                Pair.of("indexType", "MUTABLE"),
                Pair.of("keys", Lists.newArrayList(dnpKey))));
        jsEntity.asyncExecute(deleteEvent).blockingGet();
    }

    private static void refreshMutableIndex() {
        RefreshRequest refreshRequest = new RefreshRequest(BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE));
        try {
            restHighLevelClient.indices().refresh(refreshRequest, RequestOptions.DEFAULT);
        } catch (Exception e) {
            throw new RuntimeException("Unable to refresh mutable index", e);
        }
    }

    private String createEvent(List<Pair<String, Object>> elements) {
        Map<String, Object> event = Maps.newHashMap();
        elements.forEach(el -> event.put(el.getLeft(), el.getRight()));
        return Json.encode(event).orElse("");
    }

    private Map<String, Object> respToMap(String resp) {
        return Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
    }

    private JsQueryObject createQueryObject(String schemaId,
                                            String queryStringQuery) {
        return new JsQueryObject()
                .withSchemaId(schemaId)
                .withQueryStringQuery(queryStringQuery);
    }

    private JsQueryObject createQueryObjectWithSourceFiltering(String schemaId,
                                                               String queryStringQuery,
                                                               String[] includeFields,
                                                               String[] excludeFields) {
        return new JsQueryObject()
                .withSchemaId(schemaId)
                .withQueryStringQuery(queryStringQuery)
                .withIncludeFields(includeFields)
                .withExcludeFields(excludeFields);
    }

    private JsQueryObject createQueryObjectWithNestedQuery(String schemaId,
                                            String queryStringQuery,
                                            Map<String, String> nestedQueries) {
        return new JsQueryObject()
                .withSchemaId(schemaId)
                .withQueryStringQuery(queryStringQuery)
                .withNestedQueries(nestedQueries);
    }

    private JsQueryObject createQueryObjectWithOptionalParams(String schemaId,
                                                              String queryString,
                                                              String aggregationQuery,
                                                              String sortingQuery,
                                                              Map<QueryStringParamKey, Object> queryStringParams,
                                                              int resultFrom,
                                                              int resultSize,
                                                              Object[] searchAfter) {
        var jsQueryObject = new JsQueryObject()
                .withSchemaId(schemaId)
                .withQueryStringQuery(queryString)
                .withAggregationQuery(aggregationQuery)
                .withSortingQuery(sortingQuery)
                .withQueryStringParams(queryStringParams)
                .withResultFrom(resultFrom)
                .withResultSize(resultSize);

        if (searchAfter != null) {
            jsQueryObject.withSearchAfter(searchAfter);
        }

        return jsQueryObject;
    }

}
