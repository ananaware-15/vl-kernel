package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.OpensearchManagerDocumentObjectTypeDefinitionV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchCoreClientFactory;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.s3.S3BucketConfiguration;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.rule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import com.tracelink.wv.utils.util.json.JsonUtils;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.client.ResponseException;
import org.opensearch.common.xcontent.XContentFactory;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.RequestCharged;

import java.lang.reflect.Field;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.anyMap;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;


@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLRedisClientRegistry.class, Gen2WVFileOperationsUtils.class, GetObjectResponse.class, ResponseBytes.class, ScheduledRxUtils.class, TLS3ClientRxImpl.class, BaseS3Client.class, S3Utils.class,XContentFactory.class, ElasticsearchCoreClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchUtils.class, ElasticsearchClientRxImpl.class, FeatureToggleClient.class, TransportClientRxImpl.class, ResponseException.class, SubTypeUtils.class, BaseWorldviewClient.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
public class TLS3ClientRxImplTest {

    @Mock
    private BaseS3Client baseS3Client;
    private ElasticsearchClientRx elasticsearchClientRx;
    private S3ClientRx s3ClientRx;
    private ContextLogger contextLogger;
    private ModuleContext moduleContext;
    private ElasticsearchClientRxImpl elasticsearchClientRxImpl;
    private WorldviewMetricRegistry worldviewMetricRegistry;
    private ClientSchemaManager clientSchemaManager;
    private AwsClientConfiguration awsClientConfiguration;

    private S3ClientRxImpl s3ClientRxUnderTest;
    private TLS3ClientRxImpl tls3ClientRxImpl;
    private String appName = "s3ClientAppRx-Tester";
    private String dataspace = "default";
    private String ownerId = "tracelink";
    private String userId = "userId";
    private String agentId = "agentId";
    private String solutionId = "solutionId";
    private String contextualOwnerId = "contextualOwnerId";
    private final String defaultOwnerId = "00000000-0000-0000-0000-000000000000";

    private DnpContextRx dnpContextRxMock;
    private DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    @Mock
    private MessageClientRx messageClientRxMock;
    private EventClientRx eventClientRxMock;
    private SolutionClient solutionClientMock;
    private List<String> schemas = new ArrayList<>();
    private Map<String, Double> counterValue;
    private Map<String, Counter> counters;
    private Map<String, Timer> timers;
    private Map<String, Long> timerValue;
    private Map<String, Long> errorTagCounters;
    @Mock
    private S3Client awsS3Client;
    @Mock
    private S3AsyncClient awsS3AsyncClient;
    @Mock
    private TransportClientRx transportClientRx;

    @Mock
    private WorldviewClientRx worldviewClientRx;
    @Mock
    private BulkResponse mockBulkResponse;
    @Mock
    private RedisClient redisClient;
    @Mock
    private WorldviewClientRxImpl mockWorldviewClientRx;
    @Mock
    private TLRedisClient mockRedisClient;
    @Mock
    private TLRedisClientProvider mockProvider;
    @Before
    public void init() throws Exception {
        // Keep one moduleContext throughout
        moduleContext = Mockito.mock(ModuleContext.class);
        MockitoAnnotations.initMocks(this);
        intOS();
        initTLS3();
    }

    private  JsonObject createGetObjectResponse(String status, String s3FileReference) {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document",String.format(
                                        "{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"%s\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}",
                                        s3FileReference
                                ))
                                .put("contentIndexStatus", status)
                        )
                        .put("firstName", "Donald")
                        .put("fkPartnerNetworkNodeId","fkPartnerNetworkNodeId")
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

    private TLAuthzTokenClient setupTokenClient() throws Exception {
        TLAuthzTokenClient tokenClientMock = Mockito.mock(TLAuthzTokenClient.class);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);
        return tokenClientMock;
    }

    private WvAccessControls setupAccessControls(TLAuthzTokenClient tokenClientMock) throws Exception {
        WvAccessControls wvAccessControls = Mockito.mock(WvAccessControls.class);
        when(wvAccessControls.hasAccess(anyString(), anyMap(), any(), anyBoolean(), any(), anyBoolean(), anyString())).thenReturn(true);
        when(wvAccessControls.getTokenClient()).thenReturn(tokenClientMock);
        return wvAccessControls;
    }

    private void setupMessageClient() throws Exception {
        // Mock the sendRequest method to return a successful Completable
        when(messageClientRxMock.sendRequest(
                eq("opensearch-manager:document-object-message-type:v1"),
                anyString(),
                any(OpensearchManagerDocumentObjectTypeDefinitionV1.class),
                any(MessageOptions.class)))
                .thenReturn(Completable.complete());

        when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.complete();
                });
    }

    private EventHeaders setupEventHeaders() {
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        return eventHeadersMock;
    }

    private void setUpClientSchemaManager(TLS3ClientRxImpl client) throws Exception {
        clientSchemaManager = PowerMockito.mock(ClientSchemaManager.class);
        Field schemaManagerField = BaseWorldviewClient.class.getDeclaredField("clientSchemaManager");
        schemaManagerField.setAccessible(true);
        schemaManagerField.set(client, clientSchemaManager);
        PowerMockito.doAnswer(invocation -> {
            TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
            String model = ResourceUtils.loadResource("s3/models/test-model.json");
            customization.setModel(model);
            String schemaId = invocation.getArgument(1);
            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            List<String> schemasMatched = new ArrayList<>();
            for (String schemaStr : schemas) {
                com.fasterxml.jackson.databind.JsonNode schema = mapper.readTree(schemaStr);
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
        }).when(client, "getLatestCustomizationFromRedis", anyString(), anyString(), any(), anyString());
        TLCustomizationCache customizationCache = Mockito.mock(TLCustomizationCache.class);
        Field contextLoggerField = BaseWorldviewClient.class.getDeclaredField("tlCustomizationCache");
        contextLoggerField.setAccessible(true);
        contextLoggerField.set(client, customizationCache);

        when(customizationCache.getCustomizationFromRedisWithSubType(anyString(), anyList(), any(), any(), anyBoolean()))
                .thenReturn(Single.just(new HashMap<>()));

        Field field = BaseWorldviewClient.class.getDeclaredField("clientSchemaManager");
        field.setAccessible(true);
        field.set(tls3ClientRxImpl, clientSchemaManager);

        Schema schema = PowerMockito.mock(Schema.class);
        JsonNode schemaNode = JsonUtils.fromString("{\"isDocument\": true}");
        when(clientSchemaManager.getSchema(anyString(), anyInt())).thenReturn(Optional.of(schema));
        when(clientSchemaManager.getSchema(anyString())).thenReturn(schema);
        when(schema.getSchemaNode()).thenReturn(schemaNode);
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document","{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"/test/2\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}")
                                .put("contentIndexStatus", "COMPLETED")
                                .put("s3ObjectReference", "/test/2")
                        )
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("fkPartnerNetworkNodeId", "fkPartnerNetworkNodeId")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );
        com.tracelink.dnp.utils.functional.Try<JsonObject> mockTryResult = com.tracelink.dnp.utils.functional.Try.success(jsonObject);

        PowerMockito.when(clientSchemaManager.rotCheckAndValidateData(
                any(Schema.class),
                any(JsonObject.class),
                anyBoolean(),
                anyString(),
                anyString(),
                anyString(),
                isNull(),
                anyBoolean()
        )).thenReturn(mockTryResult);
    }

    private void setUpWorldviewMetricRegistry() throws Exception {
        worldviewMetricRegistry = Mockito.mock(WorldviewMetricRegistry.class);

        Field metricRegistryField = BaseWorldviewClient.class.getDeclaredField("worldviewMetricRegistry");
        metricRegistryField.setAccessible(true);
        metricRegistryField.set(tls3ClientRxImpl, worldviewMetricRegistry);
        counterValue = new HashMap<>();
        initWorldviewMetricRegistryMock(moduleContext, worldviewMetricRegistry);
    }

    private void setupContextLogger(TLS3ClientRxImpl client) throws Exception {
        Field contextLoggerField = BaseWorldviewClient.class.getDeclaredField("contextLogger");
        contextLoggerField.setAccessible(true);
        contextLoggerField.set(client, Mockito.mock(ContextLogger.class));
    }

    private void setUpS3Client() {
        // Mock the getUnmodeledObjectAsBase64Encoded method to return a successful Maybe
        when(s3ClientRx.getUnmodeledObjectAsBase64Encoded(
                any(S3TypeEnum.class),
                anyString()))
                .thenReturn(Maybe.just("base64EncodedContent"));

        when(s3ClientRx.getUnmodeledObjectAsBytes(
                any(S3TypeEnum.class),
                anyString()))
                .thenReturn(Maybe.just("test file content".getBytes()));

        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", defaultOwnerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");

        // Mock ScheduledRxUtils
        mockStatic(ScheduledRxUtils.class);

        // Create the response with metadata
        GetObjectResponse response = GetObjectResponse.builder()
                .metadata(metadata)
                .build();

        // Create and properly stub the ResponseBytes mock
        ResponseBytes<GetObjectResponse> mockResponseBytes = PowerMockito.mock(ResponseBytes.class);
        PowerMockito.when(mockResponseBytes.response()).thenReturn(response);

        // Create a real CompletableFuture that's already completed
        CompletableFuture<ResponseBytes<GetObjectResponse>> completedFuture = new CompletableFuture<>();
        completedFuture.complete(mockResponseBytes);

        // Mock the S3AsyncClient to return the completed future
        when(awsS3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(completedFuture);

        // Mock ScheduledRxUtils to call the real method (which will use our mocked future)
        PowerMockito.when(ScheduledRxUtils.singleFromFuture(any(CompletableFuture.class)))
                .thenCallRealMethod();
        mockStatic(S3Utils.class);
        when(S3Utils.convertMetadataKeysToCamelCase(any()))
                .thenAnswer(invocation -> invocation.getArgument(0));

        PutObjectResponse mockPutObjectResponse = PutObjectResponse.builder()
                .eTag("\"b10b7ab66c0cd0efb3a227918223def5\"")
                .versionId("version_1")
                .build();

        // Create a completed CompletableFuture with the mock response
        CompletableFuture<PutObjectResponse> result = new CompletableFuture<>();
        result.complete(mockPutObjectResponse);

        // Mock the s3AsyncClient.putObject method
        when(awsS3AsyncClient.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(result);
    }

    private void setUpDnpContext() {
        // Mock the chain: dnpContextRx.transport().messages()
        when(dnpContextRxMock.transport()).thenReturn(transportClientRx);
        when(transportClientRx.messages()).thenReturn(messageClientRxMock);

        // Mock the chain: dnpContextRx.worldview().s3()
        when(dnpContextRxMock.worldview()).thenReturn(worldviewClientRx);
        when(worldviewClientRx.s3()).thenReturn(s3ClientRx);

        ConfigurationClient mockedConfigurationClient = mock(ConfigurationClient.class);
        when(mockedConfigurationClient.getValue(anyString(), any(), any())).thenReturn(false);
        Mockito.when(dnpContextRxMock.configuration()).thenReturn(mockedConfigurationClient);

        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        Mockito.when(dnpPolicyClientRxImplMock.verify("policy that returns false")).thenReturn(Single.just(false));
        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);
    }

    private void setupMockitoStubbings(TLS3ClientRxImpl clientUnderTest) throws Exception {

        mockStatic(Gen2WVFileOperationsUtils.class);

        // Set up the mock chain for dnpContextRx.worldview().getRawS3Client()
        when(dnpContextRxMock.worldview()).thenReturn(mockWorldviewClientRx);
        when(mockWorldviewClientRx.getRawS3Client()).thenReturn(s3ClientRxUnderTest);
        when(mockWorldviewClientRx.s3()).thenReturn(s3ClientRx);

        PutTagsResult putTagsResult = new PutTagsResult("tag");

        PowerMockito.when(Gen2WVFileOperationsUtils.updateTags(
                any(),
                any(),
                any(),
                any()
        )).thenReturn(Single.just(List.of(putTagsResult)));

        PowerMockito.when(Gen2WVFileOperationsUtils.validateAttachment(any(), any(), any()))
                .thenReturn(Single.just(Pair.of("ignoreReturn", new RftFileAttachment())));

        PowerMockito.doReturn("userId").when(tls3ClientRxImpl, "getUserId");
        TLRedisClient tlRedisClient = Mockito.mock(TLRedisClient.class);
        when(redisClient.init()).thenReturn(Single.just(tlRedisClient));

        PowerMockito.doReturn(Single.just(createPutObjectResponse()))
                .when(tls3ClientRxImpl, "indexIntoOpensearch", any(), any(), any(), any());

        doReturn("devkubvir-devtest03-dnp-static")
                .when(tls3ClientRxImpl)
                .getBucketByType(any(S3TypeEnum.class));
    }

    public TLS3ClientRxImpl createMockClient() throws Exception {
        setUpBaseS3Client();
        TestUtils.setupMicrometerMetrics();
        mockStatic(S3Utils.class);
        TestUtils.setupMicrometerMetrics();
        elasticsearchClientRx = Mockito.mock(ElasticsearchClientRx.class);
        s3ClientRx = Mockito.mock(S3ClientRx.class);
        contextLogger = Utils.createStartUpLogger(TLS3ClientRxImpl.class, moduleContext);

        TLAuthzTokenClient tokenClientMock = setupTokenClient();
        WvAccessControls wvAccessControls = setupAccessControls(tokenClientMock);
        EventHeaders eventHeadersMock = setupEventHeaders();

        eventClientRxMock = Mockito.mock(EventClientRx.class);
        solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id()).thenReturn(solutionId);

        awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        moduleContext = Mockito.mock(ModuleContext.class);

        TLS3ClientRxImpl tls3ClientRxImpl1 = new TLS3ClientRxImpl(elasticsearchClientRx,
                s3ClientRxUnderTest,
                contextLogger,
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsS3AsyncClient,
                worldviewMetricRegistry,
                clientSchemaManager,
                solutionClientMock,
                redisClient,
                eventClientRxMock,
                messageClientRxMock,
                WvFactGenerationConfig.create(false, false),
                wvAccessControls,
                moduleContext,
                Mockito.mock(S3ClientRxCacheAdapter.class),
                S3ClientOwner.TRACELINK_TWF,
                dnpContextRxMock);
        tls3ClientRxImpl = PowerMockito.spy(tls3ClientRxImpl1);

        mockRedisClient = Mockito.mock(TLRedisClient.class);
        mockProvider = Mockito.mock(TLRedisClientProvider.class);

        mockStatic(TLRedisClientRegistry.class);
        when(TLRedisClientRegistry.getProvider()).thenReturn(mockProvider);
        when(mockProvider.getClient()).thenReturn(Single.just(mockRedisClient));

        return tls3ClientRxImpl;
    }

    private Single<BulkResponse> mockBulkResponse() {
        return Single.just(new BulkResponse(new BulkItemResponse[1], 0));
    }

    public void intOS() {
        elasticsearchClientRxImpl = Mockito.mock(ElasticsearchClientRxImpl.class);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);
        Mockito.when(elasticsearchClientRxImpl.indexForICS(any(), anyList(), any(), any())).thenReturn(mockBulkResponse());
        when(mockBulkResponse.hasFailures()).thenReturn(false);
        when(elasticsearchClientRxImpl.indexForICS(
                any(ESIndexTypeEnum.class),
                anyList(),
                eq(DocWriteRequest.OpType.INDEX),
                eq(ESApiVersionEnum.V1)))
                .thenReturn(Single.just(mockBulkResponse));
    }

    private void setUpBaseS3Client() throws Exception {

        Map<String, S3BucketConfiguration> mockBucketMap = new HashMap<>();

        // Create mock S3BucketConfiguration
        S3BucketConfiguration mockBucketConfig = new S3BucketConfiguration(
                "devkubvir-devtest03-dnp-static",
                "devkubvir-devtest03-dnp-static",
                false, // clientSideEncryption
                true,  // serverSideEncryption
                true,  // defaultBucket
                false  // archiveBucket
        );

        mockBucketMap.put("modeled-object", mockBucketConfig);
        mockBucketMap.put("unmodeled-object", mockBucketConfig);
        mockBucketMap.put("static", mockBucketConfig);
        mockBucketMap.put("dynamic", mockBucketConfig);

        // Use reflection to set the protected field on the mock
        Field bucketMapField = BaseS3Client.class.getDeclaredField("bucketMap");
        bucketMapField.setAccessible(true);
        bucketMapField.set(baseS3Client, mockBucketMap);

        // Set s3AsyncClient field
        Field field1 = BaseS3Client.class.getDeclaredField("tokenClient");
        field1.setAccessible(true);
        field1.set(baseS3Client, setupTokenClient());

        Field field2 = BaseS3Client.class.getDeclaredField("s3AsyncClient");
        field2.setAccessible(true);
        field2.set(baseS3Client, awsS3AsyncClient);

        // Mock the constructor to return our configured mock
        PowerMockito.whenNew(BaseS3Client.class)
                .withAnyArguments()
                .thenReturn(baseS3Client);
    }

    public void initTLS3() throws Exception {
        tls3ClientRxImpl = createMockClient();

        setUpDnpContext();
        setUpClientSchemaManager(tls3ClientRxImpl);
        setupContextLogger(tls3ClientRxImpl);
        setUpWorldviewMetricRegistry();
        setupMessageClient();
        setUpS3Client();
        setupMockitoStubbings(tls3ClientRxImpl);
    }

    private PutObjectResponse createPutObjectResponse() {
        return PutObjectResponse.builder()
                .eTag("\"b10b7ab66c0cd0efb3a227918223def5\"")
                .expiration(Instant.now().toString())
                .requestCharged(RequestCharged.REQUESTER)
                .versionId("version_1")
                .build();
    }

    private Single<Pair<Map<String, String>, JsonObject>> createMockModeledObjectAndMetadataResponse(
            String status, String s3FileReference) {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");
        metadata.put("dataVersion", "123");

        JsonObject objectFromStore = createGetObjectResponse(status, s3FileReference);
        return Single.just(Pair.of(metadata, objectFromStore));
    }

    /**
     * Unit test for upserting a modeled object to S3 and OpenSearch using TLS3.
     * <p>
     * This test simulates the upsert operation for a non-document type schema using a dynamic S3 type.
     * It constructs a sample JSON payload representing a user object, mocks the required dependencies,
     * and verifies that the upsert operation completes successfully without errors.
     * </p>
     *
     * @throws Exception if an error occurs during the test execution.
     */
    @Test
    public void testUpsertWithTLS3() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("fkPartnerNetworkNodeId","fkPartnerNetworkNodeId")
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

        Schema schema = PowerMockito.mock(Schema.class);
        when(clientSchemaManager.getSchema(anyString(), anyInt())).thenReturn(Optional.of(schema));
        PowerMockito.doReturn(Single.just(new JsonObject())).when(tls3ClientRxImpl,
                "getModeledObjectInternal", any(), anyString());

        when(awsS3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.failedFuture(
                        NoSuchKeyException.builder()
                                .message("NoSuchKeyException")
                                .build()
                ));

        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(resp -> contextLogger.info("Success response: " + resp))
                .doOnError(err -> contextLogger.error("Error occurred during upsert", err))
                .test();  // Subscribes to the stream

        // Wait until the stream finishes (if needed)
        testObserver.awaitTerminalEvent();

        // Assert no errors and capture result
        testObserver.assertNoErrors();

        // Optionally, log the result again (from testObserver)
        if (!testObserver.values().isEmpty()) {
            Object result = testObserver.values().get(0);
            contextLogger.info("Captured result via test observer: " + result);
        } else {
            contextLogger.warn("No values emitted by the stream.");
        }
        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(0))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", jsonObject.containsKey("data"));
        assertNotNull("The 'data' field should not be null", jsonObject.getValue("data"));
    }

    /**
     * Unit test to verify that upserting a modeled object with a null keyRelative fails as expected.
     * <p>
     * This test simulates an upsert operation using a dynamic S3 type where the keyRelative is null.
     * It verifies that the method under test throws an appropriate error message, ensuring that
     * null or empty keys are not allowed during upsert operations.
     * </p>
     *
     * @throws Exception if an unexpected error occurs during test execution.
     */
    @Test
    public void testUpsertWithTLS3KeyRelativeIsNull() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = null;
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


        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(resp -> contextLogger.info("Success response: " + resp))
                .doOnError(err -> contextLogger.error("Error occurred during upsert", err))
                .test();  // Subscribes to the stream

        // Wait until the stream finishes (if needed)
        testObserver.awaitTerminalEvent();

        // Assert no errors and capture result
        testObserver.assertErrorMessage("keyRelative cannot be empty");
        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(0))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", jsonObject.containsKey("data"));
        assertNotNull("The 'data' field should not be null", jsonObject.getValue("data"));
    }

    /**
     * Unit test to verify that an upsert operation fails with an AccessDeniedException
     * when the user does not have sufficient permissions to access the S3 resource.
     * <p>
     * This test simulates an upsert request for a modeled object using a dynamic S3 type
     * where the access check explicitly fails. It ensures that the system correctly throws
     * an "Access Denied" error when access control conditions are not met.
     * </p>
     *
     *
     * @throws Exception if any unexpected errors occur during test execution.
     */
    @Test
    public void testUpsertWithTLS3AccessDenied() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";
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

        PowerMockito.doReturn(false).when(tls3ClientRxImpl, "hasAccess", anyString(), anyBoolean(), any(), anyBoolean());

        tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(e -> e instanceof AccessDeniedException &&
                        "Access Denied".equals(e.getMessage()));

        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(resp -> contextLogger.info("Success response: " + resp))
                .doOnError(err -> contextLogger.error("Error occurred during upsert", err))
                .test();  // Subscribes to the stream

        // Wait until the stream finishes (if needed)
        testObserver.awaitTerminalEvent();

        // Assert no errors and capture result
        testObserver.assertError(e -> e instanceof AccessDeniedException &&
                "Access Denied".equals(e.getMessage()));
        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(0))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", jsonObject.containsKey("data"));
        assertNotNull("The 'data' field should not be null", jsonObject.getValue("data"));
    }

    /**
     * Unit test to verify upsert behavior when the document has an "IN_PROGRESS" contentIndexStatus
     * and a different s3ObjectReference than the existing one.
     * <p>
     * This test simulates a scenario where the modeled object being upserted represents a document
     * that is currently undergoing indexing (status = "IN_PROGRESS") and has a new S3 object reference.
     * The test ensures that the upsert operation proceeds successfully without errors in this case.
     * </p>
     *
     *
     * @throws Exception if any unexpected error occurs during test execution.
     */
    @Test
    public void testUpsertWithTLS3UpdateStatusInProgressAndS3FileReferenceDifferent() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document","{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"test2\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}")

                        )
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

        PowerMockito.doReturn(createMockModeledObjectAndMetadataResponse("IN_PROGRESS", "/test/1"))
                .when(tls3ClientRxImpl, "getModeledObjectAndMetadataInternal", any(), anyString());

        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(resp -> contextLogger.info("Success response: " + resp))
                .doOnError(err -> contextLogger.error("Error occurred during upsert", err))
                .test();  // Subscribes to the stream

        // Wait until the stream finishes (if needed)
        testObserver.awaitTerminalEvent();

        // Assert no errors and capture result
        testObserver.assertNoErrors();

        // Optionally, log the result again (from testObserver)
        if (!testObserver.values().isEmpty()) {
            Object result = testObserver.values().get(0);
            contextLogger.info("Captured result via test observer: " + result);
        } else {
            contextLogger.warn("No values emitted by the stream.");
        }
        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(1))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", jsonObject.containsKey("data"));
        assertNotNull("The 'data' field should not be null", jsonObject.getValue("data"));

    }

    /**
     * Unit test to verify upsert behavior when the document has an "COMPLETED" contentIndexStatus
     * and a same s3ObjectReference than the existing one.
     * <p>
     * This test simulates a scenario where the modeled object being upserted represents a document
     * that is currently undergoing indexing (status = "COMPLETED") and has same S3 object reference.
     * The test ensures that the payload is first saved into S3 then fetches the searchTerm from s3 update
     * payload and save it inot opensearch
     * </p>
     *
     *
     * @throws Exception if any unexpected error occurs during test execution.
     */
    @Test
    public void testUpsertWithTLS3UpdateWithCompletedStatusSameS3Reference() throws Exception {
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document","{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"/test/2\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}")
                                .put("contentIndexStatus", "COMPLETED")
                                .put("s3ObjectReference", "/test/2")
                        )
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("fkPartnerNetworkNodeId", "fkPartnerNetworkNodeId")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        WorldviewClientRxImpl mockWorldviewClient = PowerMockito.mock(WorldviewClientRxImpl.class);
        when(dnpContextRxMock.worldview()).thenReturn(mockWorldviewClient);
        when(mockWorldviewClient.s3()).thenReturn(s3ClientRx);

        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";

        PowerMockito.doReturn(createMockModeledObjectAndMetadataResponse("COMPLETED", "/test/2"))
                .when(tls3ClientRxImpl, "getModeledObjectAndMetadataInternal", any(), anyString());

        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(resp -> contextLogger.info("Success response: " + resp))
                .doOnError(err -> contextLogger.error("Error occurred during upsert", err))
                .test();  // Subscribes to the stream

        // Wait until the stream finishes (if needed)
        testObserver.awaitTerminalEvent();

        // Assert no errors and capture result
        testObserver.assertNoErrors();

        // Optionally, log the result again (from testObserver)
        if (!testObserver.values().isEmpty()) {
            Object result = testObserver.values().get(0);
            contextLogger.info("Captured result via test observer: " + result);
        } else {
            contextLogger.warn("No values emitted by the stream.");
        }
        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(0))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", jsonObject.containsKey("data"));
        assertNotNull("The 'data' field should not be null", jsonObject.getValue("data"));
    }

    /**
     * Unit test to verify upsert behavior when the document has an "FAILED" contentIndexStatus
     * and a same s3ObjectReference than the existing one.
     * <p>
     * This test simulates a scenario where the modeled object being upserted represents a document
     * that is currently undergoing indexing (status = "FAILED") and has same S3 object reference.
     * The test ensures that the upsert operation proceeds successfully without errors in this case.
     * </p>
     *
     *
     * @throws Exception if any unexpected error occurs during test execution.
     */
    @Test
    public void testUpsertWithTLS3UpdateWithFailedStatusSameS3Reference() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document","{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"test2\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}")
                                .put("contentIndexStatus", "IN_PROGRESS")
                                .put("s3ObjectReference", "test2")
                        )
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

        PowerMockito.doReturn(createMockModeledObjectAndMetadataResponse("FAILED", "/test/2"))
                .when(tls3ClientRxImpl, "getModeledObjectAndMetadataInternal", any(), anyString());

        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(resp -> contextLogger.info("Success response: " + resp))
                .doOnError(err -> contextLogger.error("Error occurred during upsert", err))
                .test();  // Subscribes to the stream

        // Wait until the stream finishes (if needed)
        testObserver.awaitTerminalEvent();

        // Assert no errors and capture result
        testObserver.assertNoErrors();

        // Optionally, log the result again (from testObserver)
        if (!testObserver.values().isEmpty()) {
            Object result = testObserver.values().get(0);
            contextLogger.info("Captured result via test observer: " + result);
        } else {
            contextLogger.warn("No values emitted by the stream.");
        }
        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(1))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", jsonObject.containsKey("data"));
        assertNotNull("The 'data' field should not be null", jsonObject.getValue("data"));
    }

    /**
     * Unit test to verify that an upsert operation is handled correctly when the document's
     * contentIndexStatus is "COMPLETED" and the s3ObjectReference differs from the existing one.
     * <p>
     * This test simulates a scenario where a modeled object (representing a document) has already
     * been indexed (status = "COMPLETED"), but the new payload references a different S3 object.
     * The test ensures that the system correctly handles this case.
     * </p>
     *
     * @throws Exception if any unexpected error occurs during test execution.
     */
    @Test
    public void testUpsertWithTLS3UpdateWithCompletedStatusDifferentS3Reference() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document","{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"attachments=s3qa-test:tlqeWVProfileAutomation\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}")
                                .put("contentIndexStatus", "IN_PROGRESS")
                                .put("s3ObjectReference", "/test/3")
                        )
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
        PowerMockito.doReturn(createMockModeledObjectAndMetadataResponse("COMPLETED", "/test/2"))
                .when(tls3ClientRxImpl, "getModeledObjectAndMetadataInternal", any(), anyString());

        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(resp -> contextLogger.info("Success response: " + resp))
                .doOnError(err -> contextLogger.error("Error occurred during upsert", err))
                .test();  // Subscribes to the stream

        // Wait until the stream finishes (if needed)
        testObserver.awaitTerminalEvent();

        // Assert no errors and capture result
        testObserver.assertNoErrors();

        // Optionally, log the result again (from testObserver)
        if (!testObserver.values().isEmpty()) {
            Object result = testObserver.values().get(0);
            contextLogger.info("Captured result via test observer: " + result);
        } else {
            contextLogger.warn("No values emitted by the stream.");
        }
        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(1))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", jsonObject.containsKey("data"));
        assertNotNull("The 'data' field should not be null", jsonObject.getValue("data"));
    }

    /**
     * Unit test to verify the upsert behavior when the document's contentIndexStatus is "FAILED"
     * and the new payload contains a different s3ObjectReference.
     * <p>
     * This test simulates a scenario where a previously indexed document has failed indexing
     * (status = "FAILED"), and a new upsert request is issued with a modified S3 object reference.
     * The test ensures that the system handles this scenario correctly
     * </p>
     *
     *
     * @throws Exception if any unexpected error occurs during test execution.
     */
    @Test
    public void testUpsertWithTLS3UpdateWithFailedStatusDifferentS3Reference() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document","{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"attachments=s3qa-test:tlqeWVProfileAutomation\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}")
                                .put("contentIndexStatus", "IN_PROGRESS")
                                .put("s3ObjectReference", "/test/3")
                        )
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
        PowerMockito.doReturn(createMockModeledObjectAndMetadataResponse("FAILED", "/test/2"))
                .when(tls3ClientRxImpl, "getModeledObjectAndMetadataInternal", any(), anyString());

        TestObserver<PutObjectResponse> testObserver =tls3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(resp -> contextLogger.info("Success response: " + resp))
                .doOnError(err -> contextLogger.error("Error occurred during upsert", err))
                .test();  // Subscribes to the stream

        // Wait until the stream finishes (if needed)
        testObserver.awaitTerminalEvent();

        // Assert no errors and capture result
        testObserver.assertNoErrors();

        // Optionally, log the result again (from testObserver)
        if (!testObserver.values().isEmpty()) {
            Object result = testObserver.values().get(0);
            contextLogger.info("Captured result via test observer: " + result);
        } else {
            contextLogger.warn("No values emitted by the stream.");
        }
        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(1))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", jsonObject.containsKey("data"));
        assertNotNull("The 'data' field should not be null", jsonObject.getValue("data"));
    }

    /**
     * Unit test to verify the upsert behavior when an existing S3 object has a COMPLETED status,
     * and the incoming payload contains a document with IN_PROGRESS contentIndexStatus
     * and same s3ObjectReference
     * Verifies that the decider handler is invoked (document is being processed async)
     * and the upsert operation completes successfully.
     */
    @Test
    public void testUpsertWithTLS3_WhenStatusIsCompletedAndPayloadHasInProgress_ShouldInvokeAsyncDocProcessing() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";

        JsonObject payload = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document", "{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"attachments=s3qa-test:tlqeWVProfileAutomation\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}")
                                .put("contentIndexStatus", "IN_PROGRESS")
                                .put("s3ObjectReference", "/test/3")
                        )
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

        PowerMockito.doReturn(createMockModeledObjectAndMetadataResponse("COMPLETED", "/test/2"))
                .when(tls3ClientRxImpl, "getModeledObjectAndMetadataInternal", any(), anyString());

        // Act
        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl
                .upsertModeledObjectTLS3(s3TypeEnum, keyRelative, payload, null, elasticsearchClientRx, ESIndexTypeEnum.MUTABLE)
                .doOnSuccess(response -> contextLogger.info("Success response: {}", response))
                .doOnError(error -> contextLogger.error("Error occurred during upsert", error))
                .test();

        testObserver.awaitTerminalEvent();

        // Assert
        testObserver.assertNoErrors();
        testObserver.assertValueCount(1);

        PowerMockito.verifyPrivate(tls3ClientRxImpl, times(1))
                .invoke("sendRequestToDeciderHandler", any(), anyString(), anyString(), anyString());

        assertTrue("jsonObject should contain the 'data' key after the operation", payload.containsKey("data"));
        assertNotNull("The 'data' field should not be null", payload.getValue("data"));
    }

    /**
     * Unit test to verify the upsert behavior when ESIndexType for documentType object is WRITE_ONCE then exception
     * must be throwm
     * Verifies that the exception is thrown
     */
    @Test
    public void testUpsertWithTLESIndexTypeAsWRITE_ONCE() throws Exception {
        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
        String keyRelative = "keyRelative";

        JsonObject payload = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("documentDetails", new JsonObject()
                                .put("document", "{\"version\":1,\"uploadedDateTime\":1,\"uploadedByUser\":\"ME\",\"fileName\":\"profilePhoto.jpg\",\"fileExtension\":\"jpg\",\"mimeType\":\"application\",\"s3FileReference\":\"attachments=s3qa-test:tlqeWVProfileAutomation\",\"fileSize\":1113,\"fileStatus\":\"ATTACHED\",\"priorVersions\":[]}")
                                .put("contentIndexStatus", "IN_PROGRESS")
                                .put("s3ObjectReference", "/test/3")
                        )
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

        PowerMockito.doReturn(Single.just(createGetObjectResponse("COMPLETED", "/test/2")))
                .when(tls3ClientRxImpl, "getModeledObjectInternal", any(), anyString());

        // Act
        TestObserver<PutObjectResponse> testObserver = tls3ClientRxImpl
                .upsertModeledObjectTLS3(s3TypeEnum, keyRelative, payload, null, elasticsearchClientRx, ESIndexTypeEnum.WRITE_ONCE)
                .doOnSuccess(response -> contextLogger.info("Success response: {}", response))
                .doOnError(error -> contextLogger.error("Error occurred during upsert", error))
                .test();

        testObserver.awaitTerminalEvent();

        // Assert
        testObserver.assertError(BadRequestException.class);
        testObserver.assertErrorMessage("Persisting document type object is not supported for non-mutable index types.");
    }

    public void initWorldviewMetricRegistryMock(ModuleContext moduleContext, WorldviewMetricRegistry worldviewMetricRegistry) throws WvClientException {
        TestUtils.setupMicrometerMetrics();

        counters = new HashMap<>();
        timers = new HashMap<>();
        counterValue = new HashMap<>();
        timerValue = new HashMap<>();
        errorTagCounters = new HashMap<>();

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);

        // mock counters
        Mockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistry).getCounter(any(WorldviewMetricsEnum.class));

        Mockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_SUCCESS_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistry).getSuccessCounter(any(WorldviewMetricsEnum.class));

        Mockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_FAIL_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistry).getFailureCounter(any(WorldviewMetricsEnum.class));

        Mockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            Throwable ex = inv.getArgument(1);
            String metricName = metricsEnum + "_FAIL_COUNTER";
            String errorTagKey = ex.getClass().getSimpleName() + ErrorHandlingUtils.getErrorCode(ex);
            errorTagCounters.put(errorTagKey, errorTagCounters.getOrDefault(errorTagKey, 0L) + 1);
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistry).getFailureCounter(any(WorldviewMetricsEnum.class), any(Throwable.class));

        // mock timers
        Mockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistry).getTimer(any(WorldviewMetricsEnum.class));

        Mockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_SUCCESS_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistry).getSuccessTimer(any(WorldviewMetricsEnum.class));

        Mockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_FAIL_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistry).getFailureTimer(any(WorldviewMetricsEnum.class));

        Mockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_FAIL_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistry).getFailureTimer(any(WorldviewMetricsEnum.class), any(Throwable.class));
    }

    public Timer mockTimer(DefaultMetricRegistry metricRegistry, String metricName) {
        Timer timer = Mockito.mock(Timer.class);

        Mockito.doAnswer(inv1 -> {
            long duration = inv1.getArgument(0);
            return timerValue.compute(metricName, (key1, value) -> {
                if (value == null) {
                    value = 0L;
                }
                return value + duration;
            });
        }).when(timer).record(anyLong(), any(TimeUnit.class));

        Mockito.doAnswer(inv1 -> timerValue.getOrDefault(metricName, 0L)).when(timer).count();

        // Optional but recommended to avoid UnfinishedStubbingException on inspection
        Mockito.doReturn("MockedTimer[" + metricName + "]").when(timer).toString();

        return timer;
    }


    public Counter mockCounter(DefaultMetricRegistry metricRegistry, String metricName) {
        Counter counter = Mockito.spy(metricRegistry.counter(TLS3ClientRxImplTest.class, metricName));
        Mockito.doAnswer(inv1 -> {
            double val = inv1.getArgument(0);
            return counterValue.compute(metricName, (key1, value) -> {
                if (value == null) {
                    value = 0D;
                }
                return value + val;
            });
        }).when(counter).increment(anyDouble());
        Mockito.doAnswer(inv1 -> {
            double val = counterValue.getOrDefault(metricName, 0.0);
            return val;
        }).when(counter).count();
        return counter;
    }
}