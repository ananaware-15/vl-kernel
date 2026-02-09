package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.http.HttpClient;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Collections;
import java.util.ArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.times;
import static org.powermock.api.mockito.PowerMockito.doAnswer;

/**
 * Tests for the BaseS3Client
 */
@PrepareForTest({DefaultMetricRegistry.class})
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*",
        "javax.management.*", "javax.net.ssl.*", "javax.crypto.*"})
public class BaseS3ClientTest {

    static BaseS3Client baseS3ClientUnderTest ;
    static BaseS3Client baseS3ClientUnderTest1 ;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";
    static String userId = "userId";
    static String solutionId = "solutionId";
    static String contextualOwnerId = "contextualOwnerId";

    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static MessageClient messageClientMock;
    private static MessageClientRx messageClientRxMock;
    private static SolutionClient solutionClientMock;
    public static ModuleContext moduleContext;
    public static ContextLogger contextLogger;
    public static AwsClientConfiguration awsClientConfiguration;

    @Mock
    protected static S3Client awsS3Client; //synchronous s3Client is used by s3ClientRxImpl in few cases
    @Mock
    protected static S3AsyncClient awsAsyncS3Client;
    public static WorldviewMetricRegistry worldviewMetricRegistryMock;


    @BeforeClass
    public static void createS3ClientUnderTest() {
        //load the s3 config
        String s3config = ResourceUtils.loadResource("/unittest-s3-config.json");
        io.vertx.core.json.JsonObject moduleContextConfig = new io.vertx.core.json.JsonObject();
        moduleContextConfig.put("aws", s3config);

        //create the module context and context logger
        moduleContext = ModuleContext.builder(moduleContextConfig).build();
        contextLogger = Utils.createStartUpLogger(S3ClientImplTest.class, moduleContext);

        TestUtils.setupMicrometerMetrics();

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);

        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);

        dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        //To mock the ConfigurationClient of DnpContextRx
        ConfigurationClient mockedConfigurationClient = mock(ConfigurationClient.class);
        when(mockedConfigurationClient.getValue(anyString(), any(), any())).thenReturn(false);
        Mockito.when(dnpContextRxMock.configuration()).thenReturn(mockedConfigurationClient);

        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        Mockito.when(dnpPolicyClientRxImplMock.verify("policy that returns false")).thenReturn(Single.just(false));
        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);

        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);

        solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id())
                .thenReturn(solutionId);

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);

        awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        messageClientRxMock = Mockito.mock(MessageClientRx.class);
        messageClientMock = Mockito.mock(MessageClient.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.complete();
                });

        baseS3ClientUnderTest = new BaseS3ClientTestable(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsS3Client,
                awsAsyncS3Client,
                awsClientConfiguration,
                contextLogger,
                clientSchemaManager,
                worldviewMetricRegistryMock,
                messageClientMock,
                messageClientRxMock,
                Mockito.mock(RedisClient.class),
                solutionClientMock,
                WvFactGenerationConfig.create(false, false),
                wvAccessControls,
                moduleContext
        );
    }

    @Test
    public void testCalculateCurrentStateFromBaseState() {
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "test-workflow:testWorkflowObject")
                .put("schemaVersion", 1)
                .put("currentBaseState", "BaseState1")
                .put("currentSubState", "")
                .put("data", new JsonObject()
                        .put("currentState", "")
                        .put("firstName", "Mickey")
                        .put("lastName", "Mouse")
                );
        AtomicBoolean currentStateExistsInSchema = new AtomicBoolean(true);
        Map<String, String> metadata = new HashMap<>();
        S3Utils.populateCurrentState(currentStateExistsInSchema,
                    jsonObject,
                    metadata);
        Assert.assertEquals("BaseState1", jsonObject.getJsonObject("data").getString("currentState"));
    }

    @Test
    public void testCalculateCurrentStateFromSubState() {
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "test-workflow:testWorkflowObject")
                .put("schemaVersion", 1)
                .put("currentBaseState", "BaseState2")
                .put("currentSubState", "SubStateA")
                .put("data", new JsonObject()
                        .put("currentState", "")
                        .put("firstName", "Mickey")
                        .put("lastName", "Mouse")
                );
        AtomicBoolean currentStateExistsInSchema = new AtomicBoolean(true);
        Map<String, String> metadata = new HashMap<>();
        S3Utils.populateCurrentState(currentStateExistsInSchema,
                jsonObject,
                metadata);
        Assert.assertEquals("SubStateA", jsonObject.getJsonObject("data").getString("currentState"));
    }

    @Test
    public void testWithNonWorkflowObject() {

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "test-workflow:testWorkflowObject")
                .put("schemaVersion", 1)
                .put("currentBaseState", "")
                .put("currentSubState", "")
                .put("data", new JsonObject()
                        .put("currentState", "NonWorkflowState")
                        .put("firstName", "Mickey")
                        .put("lastName", "Mouse")
                );
        AtomicBoolean currentStateExistsInSchema = new AtomicBoolean(false);
        Map<String, String> metadata = new HashMap<>();
        S3Utils.populateCurrentState(currentStateExistsInSchema,
                jsonObject,
                metadata);
        Assert.assertEquals("NonWorkflowState", jsonObject.getJsonObject("data").getString("currentState"));
    }

    @Test
    public void testWithWorkflowObjectWithNoState() {

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "test-workflow:testWorkflowObject")
                .put("schemaVersion", 1)
                .put("currentBaseState", "")
                .put("currentSubState", "")
                .put("data", new JsonObject()
                        .put("firstName", "Mickey")
                        .put("lastName", "Mouse")
                );
        AtomicBoolean currentStateExistsInSchema = new AtomicBoolean(true);
        Map<String, String> metadata = new HashMap<>();
        S3Utils.populateCurrentState(currentStateExistsInSchema,
                jsonObject,
                metadata);
        Assert.assertNull(jsonObject.getJsonObject("data").getString("currentState"));
    }

    static class BaseS3ClientTestable extends BaseS3Client {
        public BaseS3ClientTestable(Vertx vertx,
                                       DnpHeaderData dnpHeaderData,
                                       S3Client s3Client,
                                       S3AsyncClient s3AsyncClient,
                                       AwsClientConfiguration clientConfig,
                                       ContextLogger contextLogger,
                                       ClientSchemaManager clientSchemaManager,
                                       WorldviewMetricRegistry worldviewMetricRegistry,
                                       MessageClient messageClient,
                                       MessageClientRx messageClientRx,
                                       RedisClient redisClient,
                                       SolutionClient solutionClient,
                                       WvFactGenerationConfig wvFactGenerationConfig,
                                       WvAccessControls wvAccessControls,
                                       ModuleContext moduleContext) {
            super(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig,
                    contextLogger, clientSchemaManager, worldviewMetricRegistry,
                    messageClient, messageClientRx, redisClient, solutionClient,
                    wvFactGenerationConfig, wvAccessControls, moduleContext, null);
        }
    }

    @Test
    public void testHttpClientReuse() throws ExecutionException, InterruptedException, TimeoutException {
        baseS3ClientUnderTest1 = Mockito.spy(baseS3ClientUnderTest);
        int repetitions = 5;
        String mockSourcePresignedUrl = "https://www.tracelink.com";
        List<HttpClient> capturedClients = Collections.synchronizedList(new ArrayList<>());

        doAnswer(invocation -> {
            HttpClient realClient = (HttpClient) invocation.callRealMethod();
            capturedClients.add(realClient);
            return realClient;
        }).when(baseS3ClientUnderTest1).getHttpClient();

        ExecutorService executor = Executors.newFixedThreadPool(8);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < repetitions; i++) {

            futures.add(executor.submit(() -> {
                baseS3ClientUnderTest1.readPresignedUrl(mockSourcePresignedUrl, baseS3ClientUnderTest1.getHttpClient())
                        .test()
                        .assertNoErrors();
            }));
        }

        for (Future<?> f : futures) {
            f.get(5, TimeUnit.SECONDS);
        }

        executor.shutdown();

        verify(baseS3ClientUnderTest1, times(repetitions)).getHttpClient();

        HttpClient first = capturedClients.get(0);
        for (HttpClient client : capturedClients) {
            assertSame("Expected the same HttpClient reused on every call", first, client);
        }
    }

}

