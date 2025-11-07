/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.WorkflowUtils.WorkflowState;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionresponsev1.Data;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.ActionGetTransitionActionsResponseData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.WorkflowManagerGetTransitionActionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv1.WorkflowManagerGetTransitionActionsV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.CodeSnippetTypeDefinition;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.GetTransitionConditionsResponseData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.WorkflowManagerGetTransitionConditionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsv2.WorkflowManagerGetTransitionConditionsV2;
import com.tracelink.dnp.routemanager.impl.RedisRouteEntryManager;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBProcessorChainRxBase;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxNegativeTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.APP_OWNER_SOLUTION_ASSOCIATION;
import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.DEFAULT_DELETE_MANY_LIMIT;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.REDIS_REBUILD_FLAG;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.WORKFLOW_ROUTING_HASH;
import static com.tracelink.dnp.sdk.context.worldview.utils.WvUtils.DEFAULT_MAX_PAYLOAD_SIZE_KB;
import static com.tracelink.dnp.sdk.context.worldview.utils.WvUtils.DEFAULT_WARN_PAYLOAD_SIZE_KB;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.generateRandomDnpUsers;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.randomDnpUser;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;

// TODO: add test case for getOneAfterTransaction() after it got implemented
// TODO: add test case for getManyAfterTransaction() after it got implemented
// TODO: add test case for scanAfterTransaction() after it got implemented
// TODO: add test case for queryAfterTransaction() after it got implemented
// TODO: add test case for getByIdAfterTransaction() after it got implemented
/**
 * This class includes all negative unit tests for TLDBClientRxImpl.java
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({Schedulers.class, WorkflowUtils.class, SchemaUtils.class, RedisRouteEntryManager.class})
public class TLDBClientRxNegativeTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBClientRxImplTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBClientRxImplTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);
    private final String FAILURE_MESSAGE = "Test failed. Expected to throw a mocked exception.";


    private DbConfig dbConfig;
    private TLDBDelegator delegator;
    private TLDBProcessorChainRxBase clientRx;
    private TLDatabaseRx internalTLDB = spy(new TLDatabaseRxNegativeTestImp());
    private DnpContextRx dnpContext = spy(DnpContextRx.class);
    private ConfigurationClient configurationClient = Mockito.mock(ConfigurationClient.class);
    private SolutionClient solutionClient = spy(SolutionClient.class);
    private RedisClient redisClient = mock(RedisClient.class);
    private static TLRedisClient tlRedisClient;
    private static RedisRouteEntryManager routeEntryManager;
    private EventHeaders eventHeaders = mock(EventHeaders.class);
    private Headers headers = mock(Headers.class);
    private TLDBMetricRegistry tldbMetricRegistry;
    private ModuleContext moduleContext;
    private static InstanceCacheClient cacheClient = mock(InstanceCacheClient.class);
    private static ContextCache cache = mock(ContextCache.class);;

    private static MetricClient metric;
    private static Timer timer;
    private static Counter counter;
    Query query = Query.builder().build();

    @Before
    public void before() throws Exception {
        dbConfig = DbConfig.builder()
                .setAppName(APP_NAME)
                .setDataspace(DATASPACE)
                .setDbName(DB_NAME)
                .build();

        delegator = TLDBDelegator.builder()
                .withVertx(vertx)
                .withDbName(dbConfig.getDbName())
                .withAppName(dbConfig.getAppName())
                .withDataspace(dbConfig.getDataspace())
                .withContextLogger(logger)
                .withModuleContext(ModuleContext.builder().build())
                .build();
        Whitebox.setInternalState(delegator, "internalDatabase", internalTLDB);

        //add mock metric registry to avoid npe for getOne related tests
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        TestUtils.setupMicrometerMetrics();
        tldbMetricRegistry = new TLDBMetricRegistry(TLDBClientRxImpl.class, moduleContext);

        S3ClientRxImpl s3ClientRx = PowerMockito.mock(S3ClientRxImpl.class);
        WorldviewClientRx worldviewClient = PowerMockito.mock(WorldviewClientRxImpl.class);
        when(dnpContext.worldview()).thenReturn(worldviewClient);
        when(dnpContext.worldview().s3()).thenReturn(s3ClientRx);
        routeEntryManager = mock(RedisRouteEntryManager.class);
        PowerMockito.mockStatic(RedisRouteEntryManager.class);
        PowerMockito.when(RedisRouteEntryManager.createRedisRouteEntryManager(any()))
                .thenReturn(routeEntryManager);

        clientRx = new TLDBProcessorChainRxBase(delegator);
        clientRx = spy(clientRx);
        Whitebox.setInternalState(clientRx, "dnpContext", dnpContext);
        Whitebox.setInternalState(clientRx, "tldbMetricRegistry", tldbMetricRegistry);
        doReturn(spy(TransportClientRx.class)).when(dnpContext).transport();
        doReturn(spy(Headers.class)).when(dnpContext).headers();
        when(dnpContext.transport().events()).thenReturn(spy(EventClientRx.class));
        when(dnpContext.transport().messages()).thenReturn(spy(MessageClientRx.class));
        when(dnpContext.javaScript()).thenReturn(spy(JavaScriptClientRx.class));
        when(dnpContext.headers().event()).thenReturn(spy(EventHeaders.class));
        when(dnpContext.headers().event().appName()).thenReturn("mockedAppName");
        when(dnpContext.headers().event().dataSpace()).thenReturn("default");
        when(dnpContext.log()).thenReturn(logger);
        when(configurationClient.getValue("workflowEnabled", true, Boolean.class)).thenReturn(true);
        when(configurationClient.getValue("maxPayloadSizeInKb", DEFAULT_MAX_PAYLOAD_SIZE_KB, Long.class))
                .thenReturn(DEFAULT_MAX_PAYLOAD_SIZE_KB);
        when(configurationClient.getValue("warnPayloadSizeInKb", DEFAULT_WARN_PAYLOAD_SIZE_KB, Long.class))
                .thenReturn(DEFAULT_WARN_PAYLOAD_SIZE_KB);
        when(configurationClient.getValue("maxDeleteBatchSize", DEFAULT_DELETE_MANY_LIMIT, Integer.class))
                .thenReturn(DEFAULT_DELETE_MANY_LIMIT);
        when(dnpContext.configuration()).thenReturn(configurationClient);
        tlRedisClient = mock(TLRedisClient.class);
        when(redisClient.init()).thenReturn(Single.just(tlRedisClient));
        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_WORKFLOW_VERSION"), eq("redisRebuildFlag")))
            .thenReturn(Single.just("false"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + "mockContextualOwnerId"), eq(REDIS_REBUILD_FLAG)))
            .thenReturn(Single.just("false"));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId:owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        Whitebox.setInternalState(clientRx, "redisClient", redisClient);

        doReturn(Single.just(new PipelineRequestContextPack()))
                .when(clientRx)
                .requestProcessorChain(anyMap(), any(TLDBDelegator.WriteContextPack.class),
                        any(TLDBDelegator.class), anyMap(), anyMap());

        doReturn(Single.just(new PipelineRequestContextPack()))
                .when(clientRx)
                .requestProcessorChain(anyMap(), any(TLDBDelegator.WriteContextPack.class),
                        any(TLDBDelegator.class), anyMap(), anyMap(), any());

        doReturn(headers).when(dnpContext).headers();
        doReturn(eventHeaders).when(headers).event();
        doReturn("mockContextualOwnerId").when(eventHeaders).contextualOwner();
        doReturn("default").when(eventHeaders).dataSpace();
        doReturn("mockedAppName").when(eventHeaders).appName();
        doReturn(solutionClient).when(dnpContext).solution();
        doReturn("solutionId").when(solutionClient).id();

        PowerMockito.mockStatic(WorkflowUtils.class);
        when(dnpContext.instanceCache()).thenReturn(cacheClient);
        when(cacheClient.createCache()).thenReturn(cache);
        when(cacheClient.getCache()).thenReturn(cache);
        doNothing().when(cache).put(any(), any());
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.baseWorkflowBlob(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyString())).thenReturn(Single.just(TLDBTestUtils.subWorkflowBlob()));
        when(redisClient.rxGetHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, "mockContextualOwnerId")), anyString()))
                .thenReturn(Single.just("mockSubWorkflowId"));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        "owner:subType", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(tlRedisClient.rxGetHashFieldValue(eq(String.join("", "default", APP_OWNER_SOLUTION_ASSOCIATION)),
                eq(String.join("|", "mockedAppName", PROMETHEUS_OWNER_ID)), any()))
                .thenReturn(Single.just("solutionId"));

        PowerMockito.mockStatic(SchemaUtils.class);
        when(dnpContext.worldview()).thenReturn(worldviewClient);
        when(((WorldviewClientRxImpl)dnpContext.worldview()).getRawS3Client()).thenReturn(s3ClientRx);
        when(SchemaUtils.getAttachmentsMap(anyString(),any(),any(),any(),any())).thenReturn(Single.just(createMockAttachmentList()));
        when(SchemaUtils.extractSchemaId(query)).thenReturn(Try.failure(new Throwable()));

        setupThreading();
        metric = spy(MetricClient.class);
        when(dnpContext.metric()).thenReturn(metric);
        MockClock clock = new MockClock();
        MeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        timer = Timer.builder("temp").register(registry);
        when(metric.timer(any(), isA(String.class))).thenReturn(timer);
        counter = mock(Counter.class);
        when(dnpContext.metric().counter(any(), any(), anyList())).thenReturn(counter);
        doReturn(mock(TLAuthzTokenClient.class)).when(clientRx).getTokenClient();
    }

    private Pair<String, List<Pair<String, RftFileAttachment>>> createMockAttachmentList() {
        // Create mock RftFileAttachment
        RftFileAttachment mockAttachment = mock(RftFileAttachment.class);
        // Create a mock Pair<String, RftFileAttachment>
        Pair<String, RftFileAttachment> attachmentPair = Pair.of("attachmentKey", mockAttachment);
        // Create a list of attachments
        List<Pair<String, RftFileAttachment>> attachmentList = new ArrayList<>();
        // Return a mock Pair with the solution ID and list of attachments
        return Pair.of("mockSolutionId", attachmentList);
    }

    @After
    public void after() {
        vertx.close();
    }

    private void mockTldbGetMany() {
        ReadResult.Builder builder = ReadResult.builder();
        ReadResult readResult = builder.build();
        doReturn(Single.just(readResult)).when(internalTLDB).getMany(any(), any());
    }

    public WriteContext mockWriteContext() {
        WriteContext writeContext = new WriteContext();
        Whitebox.setInternalState(writeContext, "skipVerChk", false);
        Whitebox.setInternalState(writeContext, "contextLogger", logger);
        Whitebox.setInternalState(writeContext, "dnpContextRx", spy(DnpContextRx.class));
        doReturn(spy(Headers.class)).when(writeContext.getDnpContextRx().get()).headers();
        when(writeContext.getDnpContextRx().get().headers().event()).thenReturn(spy(EventHeaders.class));
        doReturn(spy(TransportClientRx.class)).when(writeContext.getDnpContextRx().get()).transport();
        when(writeContext.getDnpContextRx().get().transport().events()).thenReturn(spy(EventClientRx.class));
        when(writeContext.getDnpContextRx().get().transport().messages()).thenReturn(spy(MessageClientRx.class));
        when(writeContext.getDnpContextRx().get().log()).thenReturn(logger);
        return writeContext;
    }

    public ReadContext mockReadContext() {
        ReadContext readContext = new ReadContext();
        Whitebox.setInternalState(readContext, "keyOnly", false);
        Whitebox.setInternalState(readContext, "contextLogger", logger);
        return readContext;
    }

    @Test
    public void insertOneNegativeTest() {
        WriteContext mockContext = mockWriteContext();
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of(WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
                true));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.insertOne(TLDBTestUtils.getRegularJson(), mockContext).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void saveOneNegativeTest() {
        mockTldbGetMany();
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.saveOne(randomDnpUser(), mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void saveOneValidationFailedNegativeTest() {
        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState", "sub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        WriteContext mockContext = mockWriteContext();

        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("new", "iewSub",
                        "baseDisplayName", "subDisplayName"))));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionActionsV1.class),
            eq(WorkflowManagerGetTransitionActionsResponseV1.class))).thenReturn(mockGetTransitionActionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
                true));
        mockTldbGetMany();
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.saveOne(TLDBTestUtils.jsonWithState("new", "newSub"), mockContext).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
    }

    @Test
    public void insertOneValidationFailedNegativeTest() {
        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("Begin", "sub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        WriteContext mockContext = mockWriteContext();
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "displayName"))));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
                true));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.insertOne(TLDBTestUtils.jsonWithState("new", "newSub"), mockContext).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
    }

    @Test
    public void saveOneInvokeConditionFailedNegativeTest() {
        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState", "originalSub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response2 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(false));
        WriteContext mockContext = mockWriteContext();
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
                true));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        mockTldbGetMany();
        try {
            clientRx.saveOne(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"), mockContext).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            System.out.println("exception " + e.getStackTrace());
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
        verify(dnpContext.transport().events(), times(1)).sendCondition(any());
        verify(dnpContext.transport().events(),
                never()).send(anyString(), any(), eq(CommonTransitionResponseV1.class));
    }

    @Test
    public void saveOneEvaluateJavascriptConditionFailedNegativeTest() {
        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response2 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "basedisplayName", "subdisplayName"))));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
                false));
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyString())).thenReturn(Single.just(TLDBTestUtils.subWorkflowBlob_withConditionSnippets()));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob_withConditionSnippets(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        mockTldbGetMany();
        try {
            clientRx.saveOne(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"), mockContext).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
        verify(dnpContext.transport().events(), times(1)).sendCondition(any());
        verify(dnpContext.transport().events(),
                never()).send(anyString(), any(), eq(CommonTransitionResponseV1.class));
    }

    @Test
    public void saveOneTransitionFailedNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any(),anyMap());

        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState", "originalSub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1()
                .withData(new Data().withIsConditionSuccess(true));
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(false));
        WriteContext mockContext = mockWriteContext();
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "basedisplayName", "subdisplayName"))));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any())).thenReturn(Completable.complete());
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionActionsV1.class),
            eq(WorkflowManagerGetTransitionActionsResponseV1.class))).thenReturn(mockGetTransitionActionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
                true));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        mockTldbGetMany();
        try {
            clientRx.saveOne(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"), mockContext).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            if (! e.getMessage().contains(TLDatabaseRxNegativeTestImp.TRANSITION_FAILED)) {
                e.printStackTrace();
            }
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.TRANSITION_FAILED));
            assertTrue(e.getMessage().contains("BadRequestException"));
        }
        verify(dnpContext.transport().events(), times(1)).sendCondition(any());
        verify(dnpContext.transport().events(), times(1)).sendTransition(any());
    }

    @Test
    public void deleteOneNegativeTest() {
        try {
            doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
            clientRx.deleteOne(randomDnpUser(), mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void getOneNegativeTest() {
        try {
            clientRx.getOne(randomDnpUser(), mockReadContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_ONE_ERROR_MSG));
        }
    }

    @Test
    public void getOneLatestNegativeTest() {
        try {
            clientRx.getOne(randomDnpUser(), mockReadContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_ONE_ERROR_MSG));
        }
    }

    @Test
    public void getByIdNegativeTest() {
        clientRx.getById(randomDnpUser(), Sets.newHashSet(Guid.type1()), mockReadContext())
                .test()
                .assertError(e -> e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_BY_ID_ERROR_MSG));
    }

    @Test
    public void getByIdLatestNegativeTest() {
        clientRx.getByIdLatest(randomDnpUser(), Sets.newHashSet(Guid.type1()), mockReadContext())
                .test()
                .assertError(e -> e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_BY_ID_ERROR_MSG));
    }

    @Test
    public void insertManyNegativeTest() {
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.insertMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void insertManyWithWorkflowOneInvalidTransitionNegativeTest() {
        List<String> docs = List.of(
                TLDBTestUtils.jsonWithState("TestSecondState", "newSub"),
                TLDBTestUtils.jsonWithState2("invalidState", "newSub")
        );

        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + "mockContextualOwnerId"), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH), anyString()))
                .thenReturn(Single.just("false"));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "basedisplayName", "subdisplayName"))));

        when(dnpContext.transport().events().send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionActionsV1.class),
                eq(WorkflowManagerGetTransitionActionsResponseV1.class)))
                .thenReturn(mockGetTransitionActionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());
        when(dnpContext.transport().events().sendTransition(any()))
                .thenReturn(Single.just(new CommonTransitionResponseV1()
                        .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data()
                                .withIsTransitionSuccess(true))));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.insertMany(docs, mockWriteContext(), false).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e){
            assertFalse(e.getMessage().contains("123: Invalid transition"));
            assertTrue(e.getMessage().contains("456: Invalid transition"));
        }

        verify(internalTLDB, never()).insertMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendCondition(any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void insertManyWithWorkflowInvalidTransitionsNegativeTest() {
        List<String> docs = List.of(
                TLDBTestUtils.jsonWithState("invalidState", "newSub"),
                TLDBTestUtils.jsonWithState2("invalidState", "newSub")
        );

        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + "mockContextualOwnerId"), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH), anyString()))
                .thenReturn(Single.just("false"));

        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "basedisplayName", "subdisplayName"))));

        when(dnpContext.transport().events().send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionActionsV1.class),
                eq(WorkflowManagerGetTransitionActionsResponseV1.class)))
                .thenReturn(mockGetTransitionActionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());
        when(dnpContext.transport().events().sendTransition(any()))
                .thenReturn(Single.just(new CommonTransitionResponseV1()
                        .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data()
                                .withIsTransitionSuccess(true))));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.insertMany(docs, mockWriteContext(), false).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e){
            assertTrue(e.getMessage().contains("123: Invalid transition"));
            assertTrue(e.getMessage().contains("456: Invalid transition"));
        }

        verify(internalTLDB, never()).insertMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void saveManyNegativeTest() {
        mockTldbGetMany();
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.saveMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void saveManyWithWorkflowOneInvalidTransitionNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response2 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "basedisplayName", "subdisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "basedisplayName2", "subdisplayName2"))));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("BadTestSecondState", "badNewSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", "newSub2"));
        mockTldbGetMany();
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        try {
            clientRx.saveMany(jsons, mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("123:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
        verify(internalTLDB, never()).saveMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void saveManyWithWorkflowMultipleInvalidTransitionsNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response2 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "bdisplayName", "sdisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "bdisplayName2", "sdisplayName2"))));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response2));
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("BadTestSecondState", "badNewSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("BadTestSecondState2", "BadNewSub2"));
        mockTldbGetMany();
        try {
            clientRx.saveMany(jsons, mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("123:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
            assertTrue(e.getMessage().contains(",456:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
        verify(dnpContext.transport().events(), never()).sendCondition(any());
        verify(internalTLDB, never()).saveMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void saveManyWithWorkflowOneInvalidConditionNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response1 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(false));
        CommonConditionResponseV1 response2 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response1), Single.just(response2));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", "newSub2"));
        mockTldbGetMany();
        try {
            clientRx.saveMany(jsons, mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("123:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
        verify(dnpContext.transport().events(), times(2)).sendCondition(any());
        verify(internalTLDB, never()).saveMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void saveManyWithWorkflowMultipleInvalidConditionsNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response1 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(false));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response1));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", "newSub2"));
        mockTldbGetMany();
        try {
            clientRx.saveMany(jsons, mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("123:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
            assertTrue(e.getMessage().contains(",456:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
        verify(dnpContext.transport().events(), times(2)).sendCondition(any());
        verify(internalTLDB, never()).saveMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void saveManyWithWorkflowOneInvalidConditionSnippetEvaluationNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response1 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response1));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any()))
            .thenReturn(mockJavascriptResponse(true), mockJavascriptResponse(false));
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyString())).thenReturn(Single.just(TLDBTestUtils.subWorkflowBlob_withConditionSnippets()));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob_withConditionSnippets(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", "newSub2"));
        mockTldbGetMany();
        try {
            clientRx.saveMany(jsons, mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("456:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
        verify(dnpContext.transport().events(), times(2)).sendCondition(any());
        verify(internalTLDB, never()).saveMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void saveManyWithWorkflowMultipleInvalidConditionSnippetEvaluationsNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response1 = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId" + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response1));
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyString())).thenReturn(Single.just(TLDBTestUtils.subWorkflowBlob_withConditionSnippets()));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob_withConditionSnippets(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(false));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", "newSub2"));
        mockTldbGetMany();
        try {
            clientRx.saveMany(jsons, mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {

            assertTrue(e.getMessage().contains("123:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
            assertTrue(e.getMessage().contains(",456:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }
        verify(dnpContext.transport().events(), times(2)).sendCondition(any());
        verify(internalTLDB, never()).saveMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void deleteManyNegativeTest() {
        try {
            doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
            clientRx.deleteMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void getManyNegativeTest() {
        try {
            clientRx.getMany(generateRandomDnpUsers(3), mockReadContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_MANY_ERROR_MSG));
        }
    }

    @Test
    public void getManyLatestNegativeTest() {
        try {
            clientRx.getManyLatest(generateRandomDnpUsers(3), mockReadContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_MANY_ERROR_MSG));
        }
    }

    @Test
    public void scanNegativeTest() {
        try {
            clientRx.scan("", 0, mockReadContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SCAN_ERROR_MSG));
        }
    }

    @Test
    public void scanLatestNegativeTest() {
        try {
            clientRx.scanLatest("", 0, mockReadContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SCAN_ERROR_MSG));
        }
    }

    @Test
    public void queryNegativeTest() {
        try {
            clientRx.query(query, mockReadContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.QUERY_ERROR_MSG));
        }
    }

    @Test
    public void queryLatestNegativeTest() {
        try {
            clientRx.queryLatest(query, mockReadContext()).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.QUERY_ERROR_MSG));
        }
    }

    @Test
    public void batchWriteNegativeTest() {
        mockTldbGetMany();
        try {
            clientRx.batchWrite(clientRx.createWriteBatch(), mockWriteContext(), true).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void batchWriteInvalidTransitionNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchWriteResultWorkflowProcessing())).when(internalTLDB).saveMany(any(),any());
        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId:owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId:workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + "mockContextualOwnerId"), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("false"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH), anyString()))
                .thenReturn(Single.just("false"));

        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("FirstState", "firstStateSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("FirstState", "firstStateSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub5",
                                "baseDisplayName2", "subDisplayName2"))));

        when(dnpContext.transport().events().send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionConditionsV2.class),
                eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.transport().events().send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionActionsV1.class),
                eq(WorkflowManagerGetTransitionActionsResponseV1.class))).thenReturn(mockGetTransitionActionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
                true));

        List<String> createJsons = new ArrayList<>();
        createJsons.add(TLDBTestUtils.getRegularJson());
        createJsons.add(TLDBTestUtils.getRegularJson2());

        List<String> updateJsons = new ArrayList<>();
        updateJsons.add(TLDBTestUtils.jsonWithState3("TestSecondState", "newSub"));
        updateJsons.add(TLDBTestUtils.jsonWithState4("TestSecondState2", "newSub2"));

        List<String> deleteJsons = new ArrayList<>();
        deleteJsons.add(TLDBTestUtils.deleteKey1());
        deleteJsons.add(TLDBTestUtils.deleteKey2());
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(StringUtils.EMPTY));
        WriteBatch batch = clientRx.createWriteBatch();
        batch.create(createJsons);
        batch.update(updateJsons);
        batch.delete(deleteJsons);
        mockTldbGetMany();
        try {
            clientRx.batchWrite(batch, mockWriteContext(), false).blockingGet();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("101:" + TLDatabaseRxNegativeTestImp.INVALID_TRANSITION));
        }

        verify(internalTLDB, never()).saveMany(any(), any());
        verify(dnpContext.transport().events(), never()).sendTransition(any());
        verify(dnpContext.transport().messages(), never()).publishFact(anyString(), any());
    }

    @Test
    public void testWorkflowSuspended() {
        String exceptionMessage = "Test exception";
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.error(new InternalServerErrorException(exceptionMessage)));
        WriteContext mockContext = mockWriteContext();

        try {
            clientRx.insertOne(TLDBTestUtils.jsonWithState("new", "newSub"), mockContext);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Workflow Processing Suspended"));
        }
    }

    @Test
    public void insertOneNegativeTest_workflowSuspendedDueToEventRoutes() {
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
            eq(WorldviewWorkflowHelper.REDIS_REBUILD_FLAG))).thenReturn(Single.just("true"));
        WriteContext mockContext = mockWriteContext();

        try {
            clientRx.insertOne(TLDBTestUtils.jsonWithState("new", "newSub"), mockContext);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Workflow Processing Suspended"));
        }
    }

    private Single<WorkflowManagerGetTransitionConditionsResponseV1> mockGetConditionSnippetResponse() {
        List<CodeSnippetTypeDefinition> snippets = new ArrayList<>();
        snippets.add(new CodeSnippetTypeDefinition().withCodeSnippet("mockSnippet"));
        return Single.just(new WorkflowManagerGetTransitionConditionsResponseV1()
            .withData(new GetTransitionConditionsResponseData()
                .withCustomTransitionConditionSnippets(snippets)));
    }

    private Single<WorkflowManagerGetTransitionActionsResponseV1> mockGetTransitionActionSnippetResponse() {
        List<com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.CodeSnippetTypeDefinition> snippets = new ArrayList<>();
        snippets.add(new com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.CodeSnippetTypeDefinition()
            .withCodeSnippet("mockSnippet"));
        return Single.just(new WorkflowManagerGetTransitionActionsResponseV1()
            .withData(new ActionGetTransitionActionsResponseData().withCustomTransitionActionSnippets(snippets)));
    }

    private Single<String> mockJavascriptResponse(boolean success) {
        return Single.just(Boolean.toString(success));
    }
}
