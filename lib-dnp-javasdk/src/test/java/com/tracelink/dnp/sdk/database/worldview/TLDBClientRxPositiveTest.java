/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.database.worldview;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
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
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.TLDBContext;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv6.DatameshPipelineManagerDataMeshFactV6;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionresponsev1.Data;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.pojos.workflowmanager.actiontransitionmessagev1.WorkflowManagerActionTransitionMessageV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.ActionGetTransitionActionsResponseData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.WorkflowManagerGetTransitionActionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv1.WorkflowManagerGetTransitionActionsV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.CodeSnippetTypeDefinition;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.GetTransitionConditionsResponseData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.WorkflowManagerGetTransitionConditionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsv2.WorkflowManagerGetTransitionConditionsV2;
import com.tracelink.dnp.pojos.workflowmanager.readworkflowversionresponsev1.WorkflowManagerReadWorkflowVersionResponseV1;
import com.tracelink.dnp.routemanager.impl.RedisRouteEntryManager;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.database.worldview.util.MockDnpContextRx;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBProcessorChainRxBase;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxNegativeTestImp;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.HashMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.APP_OWNER_SOLUTION_ASSOCIATION;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.REDIS_REBUILD_FLAG;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.WORKFLOW_ROUTING_HASH;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSITION_MESSAGE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSITION_MESSAGE_V2;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.buildSimpleDnpUserNameEQQuery;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.generateRandomDnpUsers;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_READ_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_SINGLE_BATCH_DELETE_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_SINGLE_BATCH_WRITE_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetDeleteBatchResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetReadResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetWriteBatchResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetWriteResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKey;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKeys;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;

/**
 * This class includes all positive unit tests for TLDBClientRxImpl.java
 */
@SuppressWarnings("unchecked")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class, WorkflowUtils.class, SchemaUtils.class, RedisRouteEntryManager.class})
public class TLDBClientRxPositiveTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBClientRxImplTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBClientRxImplTest";
    private final String DATASPACE = "default";
    private final String CONTEXTUAL_OWNER = "mockContextualOwnerId";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);

    private DbConfig dbConfig;
    private TLDBDelegator delegator;
    private TLDBProcessorChainRxBase clientRx;
    private TLDatabaseRx internalTLDB = spy(new TLDatabaseRxPositiveTestImp());
    private DnpContextRx dnpContext = spy(DnpContextRx.class);
    private MemcachedClientRx memcachedClient = Mockito.mock(MemcachedClientRx.class);
    private SolutionClient solutionClient = spy(SolutionClient.class);
    private RedisClient redisClient = mock(RedisClient.class);
    private static TLRedisClient tlRedisClient;
    private TLDBMetricRegistry tldbMetricRegistry;
    private TLCustomizationCache tlCustomizationCache;
    private static RedisRouteEntryManager routeEntryManager;
    private ModuleContext moduleContext;
    private static Counter counter;
    private static MetricClient metric;
    private static Timer timer;
    private static InstanceCacheClient cacheClient = mock(InstanceCacheClient.class);
    private static ContextCache cache = mock(ContextCache.class);
    private static DistributionSummary summary;
    S3ClientRxImpl s3ClientRx;
    private WvFactGenerationConfig wvFactGenerationConfig;
    private PipelineRequestContextPack contextPack;

    EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);

    @Before
    public void before() throws Exception {
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(CONTEXTUAL_OWNER);
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new Jdk8Module());

        String readResultAsJson = mapper.writeValueAsString(MOCKING_READ_RESULT);
        when(memcachedClient.get(any(String.class))).thenReturn(Maybe.just(readResultAsJson));

        dbConfig = DbConfig.builder()
                .setAppName(APP_NAME)
                .setDataspace(DATASPACE)
                .setDbName(DB_NAME)
                .build();

        delegator = spy(TLDBDelegator.builder()
                .withVertx(vertx)
                .withDbName(dbConfig.getDbName())
                .withAppName(dbConfig.getAppName())
                .withDataspace(dbConfig.getDataspace())
                .withContextLogger(logger)
                .withModuleContext(ModuleContext.builder().build())
                .build());
        Mockito.doNothing().when(delegator).recordRequestCount(any(TLDBMetricRegistry.TLDBMetricsEnum.class));
        Mockito.doNothing().when(delegator).recordTimerMetricData(any(TLDBMetricRegistry.TLDBMetricsEnum.class)
                ,any(Timer.Sample.class));

        Whitebox.setInternalState(delegator, "internalDatabase", internalTLDB);
        //add mock metric registry to avoid npe for getOne related tests
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        TestUtils.setupMicrometerMetrics();
        tldbMetricRegistry = new TLDBMetricRegistry(TLDBClientRxImpl.class, moduleContext);

        clientRx = new TLDBProcessorChainRxBase(delegator);
        clientRx = spy(clientRx);
        wvFactGenerationConfig = WvFactGenerationConfig.create(false, false);
        tlCustomizationCache = mock(TLCustomizationCache.class);
        Whitebox.setInternalState(clientRx, "dnpContext", dnpContext);
        Whitebox.setInternalState(clientRx, "tldbMetricRegistry", tldbMetricRegistry);
        Whitebox.setInternalState(clientRx, "tlCustomizationCache", tlCustomizationCache);
        Whitebox.setInternalState(clientRx, "wvFactGenerationConfig", wvFactGenerationConfig);
        doReturn(spy(TransportClientRx.class)).when(dnpContext).transport();
        doReturn(spy(Headers.class)).when(dnpContext).headers();
        routeEntryManager = mock(RedisRouteEntryManager.class);
        PowerMockito.mockStatic(RedisRouteEntryManager.class);
        PowerMockito.when(RedisRouteEntryManager.createRedisRouteEntryManager(any()))
                .thenReturn(routeEntryManager);
        when(dnpContext.transport().events()).thenReturn(spy(EventClientRx.class));
        when(dnpContext.transport().messages()).thenReturn(spy(MessageClientRx.class));
        when(dnpContext.transport().messages().getMpfVersion()).thenReturn(MPFVersion.V1);
        when(dnpContext.headers().event()).thenReturn(eventHeadersMock);
        when(dnpContext.headers().event().contextualOwner()).thenReturn(CONTEXTUAL_OWNER);
        when(dnpContext.headers().event().appName()).thenReturn("mockedAppName");
        when(dnpContext.headers().event().dataSpace()).thenReturn("default");
        when(dnpContext.headers().event().serviceId()).thenReturn("serviceId");
        when(dnpContext.javaScript()).thenReturn(spy(JavaScriptClientRx.class));
        when(dnpContext.log()).thenReturn(logger);
        ConfigurationClient mockedConfigurationClient = mock(ConfigurationClient.class);
        when(mockedConfigurationClient.getValue(anyString(), any(), any())).thenReturn(true);
        when(dnpContext.configuration()).thenReturn(mockedConfigurationClient);
        tlRedisClient = mock(TLRedisClient.class);
        when(redisClient.init()).thenReturn(Single.just(tlRedisClient));

        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_WORKFLOW_VERSION"), eq("redisRebuildFlag")))
            .thenReturn(Single.just("false"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq("redisRebuildFlag")))
            .thenReturn(Single.just("false"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + GlobalConstants.PROMETHEUS_OWNER_ID), eq("redisRebuildFlag")))
            .thenReturn(Single.just("false"));
        Whitebox.setInternalState(clientRx, "redisClient", redisClient);

        PowerMockito.mockStatic(SchemaUtils.class);
        WorldviewClientRx worldviewClient = PowerMockito.mock(WorldviewClientRxImpl.class);
        when(dnpContext.worldview()).thenReturn(worldviewClient);
        s3ClientRx = PowerMockito.mock(S3ClientRxImpl.class);
        when(((WorldviewClientRxImpl)dnpContext.worldview()).getRawS3Client()).thenReturn(s3ClientRx);
        when(SchemaUtils.getAttachmentsMap(anyString(),any(),any(),any(),any())).thenReturn(Single.just(createMockAttachmentList()));

        doReturn(Single.just(new PipelineRequestContextPack()))
                .when(clientRx)
                .requestProcessorChain(anyMap(), any(TLDBDelegator.WriteContextPack.class),
                        any(TLDBDelegator.class), anyMap(), anyMap());

        doReturn(Single.just(new PipelineRequestContextPack()))
                .when(clientRx)
                .requestProcessorChain(anyMap(), any(TLDBDelegator.WriteContextPack.class),
                        any(TLDBDelegator.class), anyMap(), anyMap(), any());

        doReturn(solutionClient).when(dnpContext).solution();
        doReturn("solutionId").when(solutionClient).id();
        doReturn(mock(TLAuthzTokenClient.class)).when(clientRx).getTokenClient();
        PowerMockito.mockStatic(WorkflowUtils.class);
        when(dnpContext.instanceCache()).thenReturn(cacheClient);
        when(cacheClient.createCache()).thenReturn(cache);
        when(cacheClient.getCache()).thenReturn(cache);
        doNothing().when(cache).put(any(), any());
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:owner:type:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of(CONTEXTUAL_OWNER + ":owner:type:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                eq(List.of("mockContextualOwnerId:workflow:object:v1", REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of(CONTEXTUAL_OWNER + ":workflow:object:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.baseWorkflowBlob(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyString())).thenReturn(Single.just(TLDBTestUtils.subWorkflowBlob()));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                        WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                        WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)),
                eq(List.of(REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of(WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, CONTEXTUAL_OWNER)), anyString()))
                .thenReturn(Single.just("mockSubWorkflowId"));
        when(tlRedisClient.rxGetHashFieldValue(eq(String.join("", "default", APP_OWNER_SOLUTION_ASSOCIATION)),
                eq(String.join("|", "mockedAppName", CONTEXTUAL_OWNER)), any()))
                .thenReturn(Single.just("mockSolutionId"));
        when(tlRedisClient.rxGetHashFieldValue(eq(String.join("", "default", APP_OWNER_SOLUTION_ASSOCIATION)),
                eq(String.join("|", "mockedAppName", PROMETHEUS_OWNER_ID)), any()))
                .thenReturn(Single.just("mockSolutionId"));

        TestUtils.setupThreading();

        metric = spy(MetricClient.class);
        when(dnpContext.metric()).thenReturn(metric);
        MockClock clock = new MockClock();
        MeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        timer = Timer.builder("temp").register(registry);
        when(metric.timer(any(), isA(String.class))).thenReturn(timer);
        counter = mock(Counter.class);
        when(dnpContext.metric().counter(any(), any(), anyList())).thenReturn(counter);
        summary = mock(DistributionSummary.class);
        when(dnpContext.metric().summary(any(), any(), anyList())).thenReturn(summary);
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

    public WriteContext mockWriteContext() {
        WriteContext writeContext = new WriteContext();
        Whitebox.setInternalState(writeContext, "skipVerChk", false);
        Whitebox.setInternalState(writeContext, "contextLogger", logger);
        return writeContext;
    }

    public ReadContext mockReadContext() {
        ReadContext readContext = new ReadContext();
        Whitebox.setInternalState(readContext, "keyOnly", false);
        Whitebox.setInternalState(readContext, "contextLogger", logger);
        return readContext;
    }

    @Test
    public void testSetPartnerNodesInTLDBContext() throws NoSuchMethodException {
        // Mock the process network ID
        when(dnpContext.headers().event().ownerId()).thenReturn("ownerId");

        TLDBContext tldbContext = spy(TLDBContext.class);
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);

        // Mock the method that returns the token client
        when(clientRx.getTokenClient()).thenReturn(tokenClient);
        String processNetworkId = "testNetworkId";
        Method method = TLDBClientRxImpl.class.getDeclaredMethod("getProcessNetworkId");
        method.setAccessible(true);
        when(clientRx.getProcessNetworkId()).thenReturn(processNetworkId);

        // Mock the memberships
        ProcessNetworkMembership membership1 = mock(ProcessNetworkMembership.class);
        ProcessNetworkMembership membership2 = mock(ProcessNetworkMembership.class);
        List<ProcessNetworkMembership> memberships = Arrays.asList(membership1, membership2);
        doReturn(memberships).when(tokenClient).getProcessNetworkMemberships();
        // Mock the partner node IDs
        List<String> partnerNodes = Arrays.asList("node1", "node2");
        List<String> partnerNodesApp = Arrays.asList("nodeApp1", "nodeApp2");
        doReturn(partnerNodes).when(clientRx).getPartnerNetworkNodeIdsFromProcessNetworkMemberships(anyString(),any());
        doReturn(partnerNodesApp).when(clientRx).getPartnerNodesFromMemberships(anyString(), anyString(), any());
        // Call the method under test

        clientRx.setPartnerNodesInTLDBContext(tldbContext);
        verify(tldbContext).setPartnerNodesForOwner(eq(partnerNodes));
        clientRx.setPartnerNodesForAppMembership(tldbContext);
        verify(tldbContext).setPartnersByAppMemberships(eq(partnerNodesApp));
    }


    @Test
    public void insertOnePositiveTest() {
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        when(dnpContext.transport().events()
                .sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any())).thenReturn(Completable.complete());
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        WriteResult actualResult = clientRx
                .insertOne(TLDBTestUtils.jsonWithState("", ""), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.transport().events(), never()).send(anyString(), any(), eq(CommonConditionResponseV1.class));
        verify(dnpContext.transport().events(), times(1)).sendTransition(any());
        verify(dnpContext.transport().messages(), times(1))
                .publishFact(eq(TRANSITION_MESSAGE), any(WorkflowManagerActionTransitionMessageV1.class));
        String writeJson = JsonObject.fromJson(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"))
                .get().toString();
        verify(delegator, times(1)).insertOne(eq(writeJson), any(), anyMap());
        ArgumentCaptor<CommonTransitionV1> argument = ArgumentCaptor.forClass(CommonTransitionV1.class);
        verify(dnpContext.transport().events()).sendTransition(argument.capture());
        assertNull(argument.getValue().getData().getFromState().getSubState());
        assertEquals("newSub", argument.getValue().getData().getToState().getSubState());

        assertNull(argument.getValue().getData().getFromState().getSubState());
        assertEquals("newSub", argument.getValue().getData().getToState().getSubState());

        ArgumentCaptor<List<String>> companyArg = ArgumentCaptor.forClass(List.class);
        verify(redisClient, times(4)).rxGetMultiHashFieldValue(anyString(), companyArg.capture());
        assertTrue(companyArg.getAllValues().get(0).get(0).contains(CONTEXTUAL_OWNER));
    }

    @Test
    public void insertOneSubStateToBaseNoSubStatePositiveTest() {
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        when(dnpContext.transport().events()
                .sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any())).thenReturn(Completable.complete());
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "baseDisplayName"))));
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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        WriteResult actualResult = clientRx
                .insertOne(TLDBTestUtils.jsonWithState("TestSecondState", ""), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.transport().events(), never()).send(anyString(), any(), eq(CommonConditionResponseV1.class));
        verify(dnpContext.transport().events(), times(1)).sendTransition(any());
        verify(dnpContext.transport().messages(), times(1))
                .publishFact(eq(TRANSITION_MESSAGE), any(WorkflowManagerActionTransitionMessageV1.class));
        String writeJson = JsonObject.fromJson(TLDBTestUtils.jsonWithState4("TestSecondState"))
                .get().toString();
        verify(delegator, times(1)).insertOne(eq(writeJson), any(), anyMap());
        ArgumentCaptor<CommonTransitionV1> argument = ArgumentCaptor.forClass(CommonTransitionV1.class);
        verify(dnpContext.transport().events()).sendTransition(argument.capture());
        assertNull(argument.getValue().getData().getFromState().getSubState());
        assertNull(argument.getValue().getData().getToState().getSubState());

        ArgumentCaptor<List<String>> companyArg = ArgumentCaptor.forClass(List.class);
        verify(redisClient, times(4)).rxGetMultiHashFieldValue(anyString(), companyArg.capture());
        assertTrue(companyArg.getAllValues().get(0).get(0).contains(CONTEXTUAL_OWNER));
    }

    @Test
    public void insertOnePositiveTestMpfV2() {
        when(dnpContext.transport().messages().getMpfVersion()).thenReturn(MPFVersion.V2);
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any())).thenReturn(Completable.complete());
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));
        WorldviewClientRx worldviewClient = PowerMockito.mock(WorldviewClientRxImpl.class);
        when(dnpContext.worldview()).thenReturn(worldviewClient);
        when(dnpContext.worldview().s3()).thenReturn(s3ClientRx);
        WriteResult actualResult = clientRx
                .insertOne(TLDBTestUtils.jsonWithState("", ""), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);
        verify(dnpContext.transport().messages(), times(1))
                .publishFact(eq(TRANSITION_MESSAGE_V2), any(WorkflowManagerActionTransitionMessageV1.class));
    }

    @Test
    public void insertOnePositiveTestDefaultToPrometheus() {
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq("redisRebuildFlag")))
                .thenReturn(Single.just(""));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of(CONTEXTUAL_OWNER + ":owner:type:v1", "",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")),
                        Single.just(Map.of(GlobalConstants.PROMETHEUS_OWNER_ID + ":owner:type:v1", "mockWorkflowVersionId",
                                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        when(dnpContext.transport().events()
                .sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any())).thenReturn(Completable.complete());
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        WriteResult actualResult = clientRx
                .insertOne(TLDBTestUtils.jsonWithState("", ""), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.transport().events(), never()).send(anyString(), any(), eq(CommonConditionResponseV1.class));
        verify(dnpContext.transport().events(), times(1)).sendTransition(any());
        String writeJson = JsonObject.fromJson(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"))
                .get().toString();
        verify(delegator, times(1)).insertOne(eq(writeJson), any(), anyMap());
        ArgumentCaptor<CommonTransitionV1> argument = ArgumentCaptor.forClass(CommonTransitionV1.class);
        verify(dnpContext.transport().events()).sendTransition(argument.capture());
        assertNull(argument.getValue().getData().getFromState().getSubState());
        assertEquals("newSub", argument.getValue().getData().getToState().getSubState());

        assertNull(argument.getValue().getData().getFromState().getSubState());
        assertEquals("newSub", argument.getValue().getData().getToState().getSubState());

        ArgumentCaptor<List<String>> companyArg = ArgumentCaptor.forClass(List.class);
        verify(redisClient, times(5)).rxGetMultiHashFieldValue(anyString(), companyArg.capture());
        assertTrue(companyArg.getAllValues().get(0).get(0).contains(CONTEXTUAL_OWNER));
        assertTrue(companyArg.getAllValues().get(1).get(0).contains(GlobalConstants.PROMETHEUS_OWNER_ID));
    }

    @Test
    public void insertOneNoWorkflowPositiveTest() {
        doReturn(Single.just(MOCKING_SINGLE_BATCH_WRITE_RESULT)).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(MOCKING_SINGLE_BATCH_WRITE_RESULT, true);

        WriteContext mockContext = mockWriteContext();
        WriteResult actualResult = clientRx
                .insertOne(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"), mockContext, true).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.transport().events(), never()).send(anyString(), any(), eq(CommonConditionResponseV1.class));
        verify(dnpContext.transport().events(), never())
                .send(anyString(), any(), eq(CommonTransitionResponseV1.class));
    }

    @Test
    public void insertOneBypassWorkflowPositiveTest() {
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));

        doReturn(Single.just(MOCKING_SINGLE_BATCH_WRITE_RESULT)).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(MOCKING_SINGLE_BATCH_WRITE_RESULT, true);

        WriteResult writeResult = clientRx.insertOne(TLDBTestUtils.jsonWithState("new", "newSub"), mockContext, true).blockingGet();

        assertEquals(expectedResult, writeResult);

        verify(dnpContext.transport().events(), never()).sendCondition(any());
    }

    @Test
    public void getOnePositiveTest() {
        ReadResult readResult = clientRx.getOne(randomKey(), mockReadContext()).blockingGet();
        assertTargetReadResult(readResult, MOCKING_READ_RESULT);
    }

    @Test
    public void deleteOnePositiveTest() {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
        doReturn(Single.just(MOCKING_SINGLE_BATCH_DELETE_RESULT)).when(internalTLDB).saveMany(any(),any());
        DeleteResult expectedResult = new WorldviewDeleteResultImpl(MOCKING_SINGLE_BATCH_DELETE_RESULT);
        String deleteKey = MOCKING_SINGLE_BATCH_DELETE_RESULT.getDeletedKeys().get(0);

        DeleteResult deleteResult = clientRx.deleteOne(deleteKey, mockWriteContext()).blockingGet();
        assertEquals(expectedResult, deleteResult);
    }

    @Test
    public void saveOnePositiveTest() {
        doReturn(Single.just(MOCKING_SINGLE_BATCH_WRITE_RESULT)).when(internalTLDB).saveMany(any(),any(),any());
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));
        WriteResult expectedResult = new WorldviewWriteResultImpl(MOCKING_SINGLE_BATCH_WRITE_RESULT, true);
        WriteResult actualResult = clientRx.saveOne(TLDBTestUtils.getRegularJson(), mockWriteContext()).blockingGet();
        assertEquals(expectedResult, actualResult);
    }

    @Test
    public void saveOneConditionSuccessfulPositiveTest() {
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState", "originalSub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        WriteResult actualResult = clientRx.saveOne(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.transport().events(),
                times(1)).sendCondition(any());
        verify(dnpContext.transport().events(),
                times(1)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(1)).publishFact(anyString(), any());
    }

    @Test
    public void saveOneSubStateToBaseNoSubStatePositiveTest() {
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState", "originalSub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "baseDisplayName"))));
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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        WriteResult actualResult = clientRx.saveOne(TLDBTestUtils.jsonWithState3("TestSecondState", ""), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.transport().events(),
                times(1)).sendCondition(any());
        verify(dnpContext.transport().events(),
                times(1)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(1)).publishFact(anyString(), any());
    }

    @Test
    public void saveOneSubTypeConditionSuccessfulPositiveTest() {
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithSubTypeAndState("TestInitialState", "originalSub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:subType", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob_withFullSnippets(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
                true));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        WriteResult actualResult = clientRx.saveOne(TLDBTestUtils.jsonWithSubTypeAndState("TestSecondState", "newSub"), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.transport().events(),
                times(1)).sendCondition(any());
        verify(dnpContext.transport().events(),
                times(1)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(1)).publishFact(anyString(), any());
    }

    @Test
    public void saveOneConditionUnchangedSuccessfulPositiveTest() {
        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState", "originalSub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        WriteContext mockContext = mockWriteContext();
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestInitialState", "originalSub",
                        "baseDisplayName", "subDisplayName"))));

        doReturn(Single.just(MOCKING_SINGLE_BATCH_WRITE_RESULT)).when(internalTLDB).saveMany(any(),any(),any());
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        WriteResult expectedResult = new WorldviewWriteResultImpl(MOCKING_SINGLE_BATCH_WRITE_RESULT, true);

        WriteResult writeResult = clientRx.saveOne(TLDBTestUtils.jsonWithState("TestInitialState", "originalSub"), mockContext).blockingGet();

        assertEquals(expectedResult, writeResult);

        verify(dnpContext.transport().events(),
                never()).send(anyString(), any(), eq(CommonConditionResponseV1.class));
        verify(dnpContext.transport().events(),
                never()).send(anyString(), any(), eq(CommonTransitionResponseV1.class));
        verify(dnpContext.transport().events(),
                never()).send(anyString(), anyString(), any(), eq(WorkflowManagerReadWorkflowVersionResponseV1.class));
    }

    @Test
    public void getOneAfterTransactionPositiveTest() {
        WriteContext mockContext = mockWriteContext();
        // Write one record, retrieve PK for get request. The dataVersion is 0.
        WriteResult writeResult = clientRx.insertOne(TLDBTestUtils.getRegularJson(), mockContext, true).blockingGet();
        String key = writeResult.documents().get(0).primaryKey();

        try {
            clientRx.getOneAfterTransaction(key, 2, mockReadContext()).blockingGet();
            fail("getOneAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction id is not present with the node at this moment"));
        }
    }

    @Test
    public void getOneLatestPositiveTest() {
        ReadResult readLatestResult = clientRx.getOneLatest(randomKey(), mockReadContext()).blockingGet();
        assertTargetReadResult(readLatestResult, MOCKING_READ_RESULT);
    }

    @Test
    public void getByIdPositiveTest() {
        clientRx.getById(randomKey(), Sets.newHashSet(Guid.type1()), mockReadContext())
                .test()
                .assertValue(res -> assertTargetReadResult(res, MOCKING_READ_RESULT));
    }

    @Test
    public void getByIdAfterTransactionPositiveTest() {
        clientRx.getByIdAfterTransaction(randomKey(), Sets.newHashSet(Guid.type1()), 1, mockReadContext())
                .test()
                .assertNoTimeout();
    }

    @Test
    public void getByIdLatestPositiveTest() {
        clientRx.getByIdLatest(randomKey(), Sets.newHashSet(Guid.type1()), mockReadContext())
                .test()
                .assertValue(res -> assertTargetReadResult(res, MOCKING_READ_RESULT));
    }

    @Test
    public void insertManyPositiveTest() {
        List<String> docs = generateRandomDnpUsers(2);

        doReturn(Single.just(MOCKING_BATCH_WRITE_RESULT)).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(MOCKING_BATCH_WRITE_RESULT, true);

        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext(), true).blockingGet();
        assertEquals(expectedResult, writeResult);
    }

    @Test
    public void insertManyWithWorkflowPositiveTest() {
        List<String> docs = List.of(
                TLDBTestUtils.jsonWithState("TestSecondState", "newSub"),
                TLDBTestUtils.jsonWithState2("TestSecondState", "newSub")
        );

        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getBatchInsertWriteResult(), true);

        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), anyString()))
                .thenReturn(Single.just("false"));

        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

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

        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext(), false).blockingGet();
        assertEquals(expectedResult, writeResult);

        verify(dnpContext.transport().events(),
                times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(2)).publishFact(anyString(), any());
    }

    @Test
    public void insertManySubStateToBaseNoSubStateTest() {
        List<String> docs = List.of(
                TLDBTestUtils.jsonWithState("TestSecondState", ""),
                TLDBTestUtils.jsonWithState2("TestSecondState", "")
        );

        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getBatchInsertWriteResult(), true);

        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), anyString()))
                .thenReturn(Single.just("false"));

        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "baseDisplayName"))));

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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext(), false).blockingGet();
        assertEquals(expectedResult, writeResult);

        verify(dnpContext.transport().events(),
                times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(2)).publishFact(anyString(), any());
    }

    @Test
    public void insertManyWithWorkflowOneTransitionFailsTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());
        List<String> docs = List.of(
                TLDBTestUtils.jsonWithState("TestSecondState", "newSub"),
                TLDBTestUtils.jsonWithState2("TestSecondState", "newSub")
        );
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), anyString()))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("false"));

        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));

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
                                .withIsTransitionSuccess(true))),
                        Single.just(new CommonTransitionResponseV1()
                        .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data()
                                .withIsTransitionSuccess(false))));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        try {
            clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("456: The event saved changes to your object and transitioned, "
                    + "but post-transition events failed."));
        }

        verify(clientRx, times(1)).insertMany(any(), any());
        verify(dnpContext.transport().events(), times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(), times(2)).publishFact(anyString(), any());
    }

    @Test
    public void insertManyWithWorkflowTransitionsFailsTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());
        List<String> docs = List.of(
                TLDBTestUtils.jsonWithState("TestSecondState", "newSub"),
                TLDBTestUtils.jsonWithState2("TestSecondState", "newSub")
        );
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), anyString()))
                .thenReturn(Single.just("false"));

        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));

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
                                        .withIsTransitionSuccess(false))),
                        Single.just(new CommonTransitionResponseV1()
                                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data()
                                        .withIsTransitionSuccess(false))));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        try {
            clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("123: The event saved changes to your object and transitioned, "
                    + "but post-transition events failed."));
            assertTrue(e.getMessage().contains("456: The event saved changes to your object and transitioned, "
                    + "but post-transition events failed."));
        }

        verify(clientRx, times(1)).insertMany(any(), any());
        verify(dnpContext.transport().events(),
                times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(2)).publishFact(anyString(), any());
    }

    @Test
    public void getManyPositiveTest() {
        ReadResult readResult = clientRx.getMany(randomKeys(2), mockReadContext()).blockingGet();
        assertTargetReadResult(readResult, TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_READ_RESULT);
    }

    @Test
    public void getManyAfterTransactionPositiveTest() {
        try {
            clientRx.getManyAfterTransaction(randomKeys(2), 2, mockReadContext()).blockingGet();
            fail("getManyAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction id is not present with the node at this moment"));
        }
    }

    @Test
    public void getManyLatestPositiveTest() {
        ReadResult readLatestResult = clientRx.getManyLatest(randomKeys(2), mockReadContext()).blockingGet();
        assertTargetReadResult(readLatestResult, TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_READ_RESULT);
    }

    @Test
    public void saveManyPositiveTest() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                anyList()))
                .thenReturn(Single.just(Map.of(CONTEXTUAL_OWNER + ":owner:type:v1", "",
                        CONTEXTUAL_OWNER + ":workflow:object:v1", "",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));
        WriteResult writeResult = clientRx.saveMany(generateRandomDnpUsers(2), mockWriteContext()).blockingGet();
        assertTargetWriteBatchResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

    @Test
    public void saveManyWithWorkflowPositiveTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getBatchInsertWriteResult(), true);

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
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));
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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", "newSub2"));
        WriteResult actualResult = clientRx.saveMany(jsons, mockWriteContext()).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(internalTLDB,
            times(1)).saveMany(any(), any());
        verify(dnpContext.transport().events(),
            times(2)).sendCondition(any());
        verify(dnpContext.transport().events(),
            times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(),
            times(2)).publishFact(anyString(), any());
    }

    @Test
    public void saveManySubStateToBaseNoSubStateTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getBatchInsertWriteResult(), true);

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState4("TestInitialState1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState4("TestInitialState2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "baseDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "baseDisplayName2"))));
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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("TestSecondState", ""));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", ""));
        WriteResult actualResult = clientRx.saveMany(jsons, mockWriteContext()).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(internalTLDB,
                times(1)).saveMany(any(), any());
        verify(dnpContext.transport().events(),
                times(2)).sendCondition(any());
        verify(dnpContext.transport().events(),
                times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(2)).publishFact(anyString(), any());
    }

    @Test
    public void deleteManyPositiveTest() {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
        DeleteResult deleteResult = clientRx.deleteMany(randomKeys(2), mockWriteContext()).blockingGet();
        assertTargetDeleteBatchResult(deleteResult, TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

    @Test
    public void scanPositiveTest() {
        ReadResult scanResult = clientRx.scan(randomKey(), 10, mockReadContext()).blockingGet();
        assertTargetReadResult(scanResult, TLDatabaseRxPositiveTestImp.MOCKING_SCAN_RESULT);
    }

    @Test
    public void scanAfterTransactionPositiveTest() {
        try {
            clientRx.scanAfterTransaction(randomKey(), 10, 2, mockReadContext()).blockingGet();
            fail("scanAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction "
                    + "id is not present with the node at this moment"));
        }
    }

    @Test
    public void scanLatestPositiveTest() {
        ReadResult scanResult = clientRx.scanLatest(randomKey(), 10, mockReadContext()).blockingGet();
        assertTargetReadResult(scanResult, TLDatabaseRxPositiveTestImp.MOCKING_SCAN_RESULT);
    }

    @Test
    public void queryNormalPositiveTest() {
        when(tlCustomizationCache.getCustomizationFromRedisWithSubType(
                anyString(),anyList(),any(TLRedisClient.class),any(ContextLogger.class),anyBoolean()))
                .thenReturn(Single.just(new HashMap<>()));
        Query query = buildSimpleDnpUserNameEQQuery("testUser", "", 10);
        when(SchemaUtils.extractSchemaId(query)).thenReturn(Try.failure(new Throwable()));
        ReadResult queryResult = clientRx.query(query, mockReadContext()).blockingGet();
        assertTargetReadResult(queryResult, TLDatabaseRxPositiveTestImp.MOCKING_QUERY_RESULT);
    }

    @Test
    public void queryAfterTransactionPositiveTest() {
        Query query = buildSimpleDnpUserNameEQQuery("test", "", 10);
        try {
            clientRx.queryAfterTransaction(query, 2, mockReadContext()).blockingGet();
            fail("queryAfterTransactionPositiveTest failed. Should throw a BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction id is not present with the node at this moment"));
        }
    }

    @Test
    public void queryLatestPositiveTest() {
        Query query = buildSimpleDnpUserNameEQQuery("test", "", 10);
        when(SchemaUtils.extractSchemaId(query)).thenReturn(Try.failure(new Throwable()));

        when(tlCustomizationCache.getCustomizationFromRedisWithSubType(
                anyString(), anyList(), any(TLRedisClient.class), any(ContextLogger.class), anyBoolean()))
                .thenReturn(Single.just(new HashMap<>()));
        ReadResult queryResult = clientRx.queryLatest(query, mockReadContext()).blockingGet();
        assertTargetReadResult(queryResult, TLDatabaseRxPositiveTestImp.MOCKING_QUERY_RESULT);
    }

    @Test
    public void createWriteBatchPositiveTest() throws DnpException {
        assertTrue(clientRx.createWriteBatch() instanceof WriteBatch);
    }

    @Test
    public void batchWritePositiveTest() throws DnpException {
        WriteBatch batch = clientRx.createWriteBatch();
        batch.create(generateRandomDnpUsers(10));
        BatchWriteResult result = clientRx.batchWrite(batch, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(result, TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

    @Test
    public void batchWriteWorkflowProcessingPositiveTest() {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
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

        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), anyString()))
                .thenReturn(Single.just("false"));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));

        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("FirstState", "firstStateSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("FirstState", "firstStateSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));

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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        List<String> createJsons = new ArrayList<>();
        createJsons.add(TLDBTestUtils.getRegularJson());
        createJsons.add(TLDBTestUtils.getRegularJson2());

        List<String> updateJsons = new ArrayList<>();
        updateJsons.add(TLDBTestUtils.jsonWithState3("TestSecondState", "newSub"));
        updateJsons.add(TLDBTestUtils.jsonWithState4("TestSecondState2", "newSub2"));

        List<String> deleteJsons = new ArrayList<>();
        deleteJsons.add(TLDBTestUtils.deleteKey1());
        deleteJsons.add(TLDBTestUtils.deleteKey2());

        WriteBatch batch = clientRx.createWriteBatch();
        batch.create(createJsons);
        batch.update(updateJsons);
        batch.delete(deleteJsons);

        BatchWriteResult actualResult = clientRx.batchWrite(batch, mockWriteContext(), false).blockingGet();
        assertTargetWriteResult(actualResult, TLDBTestUtils.getBatchWriteResultWorkflowProcessing());

        verify(internalTLDB,
                times(1)).saveMany(any(), any());
        verify(dnpContext.transport().events(),
                times(2)).sendCondition(any());
        verify(dnpContext.transport().events(),
                times(4)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(4)).publishFact(anyString(), any());
    }

    @Test
    public void batchWriteSubStateToBaseNoSubStateTest() {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
        doReturn(Single.just(TLDBTestUtils.getBatchWriteResultWorkflowProcessing())).when(internalTLDB).saveMany(any(),any());
        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState4("TestInitialState1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState4("TestInitialState2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());

        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), anyString()))
                .thenReturn(Single.just("false"));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));

        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("FirstState", "", "baseDisplayName", ""))),
                        Single.just(List.of(new WorkflowState("FirstState", "baseDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState", "baseDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "baseDisplayName2"))));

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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        List<String> createJsons = new ArrayList<>();
        createJsons.add(TLDBTestUtils.getRegularJson());
        createJsons.add(TLDBTestUtils.getRegularJson2());

        List<String> updateJsons = new ArrayList<>();
        updateJsons.add(TLDBTestUtils.jsonWithState3("TestSecondState", ""));
        updateJsons.add(TLDBTestUtils.jsonWithState4("TestSecondState2", ""));

        List<String> deleteJsons = new ArrayList<>();
        deleteJsons.add(TLDBTestUtils.deleteKey1());
        deleteJsons.add(TLDBTestUtils.deleteKey2());

        WriteBatch batch = clientRx.createWriteBatch();
        batch.create(createJsons);
        batch.update(updateJsons);
        batch.delete(deleteJsons);

        BatchWriteResult actualResult = clientRx.batchWrite(batch, mockWriteContext(), false).blockingGet();
        assertTargetWriteResult(actualResult, TLDBTestUtils.getBatchWriteResultWorkflowProcessing());

        verify(internalTLDB,
                times(1)).saveMany(any(), any());
        verify(dnpContext.transport().events(),
                times(2)).sendCondition(any());
        verify(dnpContext.transport().events(),
                times(4)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(4)).publishFact(anyString(), any());
    }

    @Test
    public void batchWriteWorkflowProcessingCreateOnlyPositiveTest() {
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

        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), anyString()))
                .thenReturn(Single.just("false"));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));

        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("FirstState", "firstStateSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("FirstState", "firstStateSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));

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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        List<String> createJsons = new ArrayList<>();
        createJsons.add(TLDBTestUtils.getRegularJson());
        createJsons.add(TLDBTestUtils.getRegularJson2());

        WriteBatch batch = clientRx.createWriteBatch();
        batch.create(createJsons);

        BatchWriteResult actualResult = clientRx.batchWrite(batch, mockWriteContext(), false).blockingGet();
        assertTargetWriteResult(actualResult, TLDBTestUtils.getBatchWriteResultWorkflowProcessing());

        verify(internalTLDB,
                times(1)).saveMany(any(), any());
        verify(dnpContext.transport().events(),
                times(0)).sendCondition(any());
        verify(dnpContext.transport().events(),
                times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(),
                times(2)).publishFact(anyString(), any());
    }

    @Test
    public void batchWriteWorkflowProcessingSuccessfullyUpdateTLDBButPostTransitionFailed() {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
        doReturn(Single.just(TLDBTestUtils.getBatchWriteResultWorkflowProcessing())).when(internalTLDB).saveMany(any(),any());
        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(false));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());

        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("workflowVersion"), Single.just("workflowVersion"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + CONTEXTUAL_OWNER), anyString()))
                .thenReturn(Single.just("false"));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));

        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("FirstState", "firstStateSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("FirstState", "firstStateSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));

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
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));


        List<String> createJsons = new ArrayList<>();
        createJsons.add(TLDBTestUtils.getRegularJson());
        createJsons.add(TLDBTestUtils.getRegularJson2());

        List<String> updateJsons = new ArrayList<>();
        updateJsons.add(TLDBTestUtils.jsonWithState3("TestSecondState", "newSub"));
        updateJsons.add(TLDBTestUtils.jsonWithState4("TestSecondState2", "newSub2"));

        List<String> deleteJsons = new ArrayList<>();
        deleteJsons.add(TLDBTestUtils.deleteKey1());
        deleteJsons.add(TLDBTestUtils.deleteKey2());

        WriteBatch batch = clientRx.createWriteBatch();
        batch.create(createJsons);
        batch.update(updateJsons);
        batch.delete(deleteJsons);

        try {
            clientRx.batchWrite(batch, mockWriteContext(), false).blockingGet();
            fail();
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("The event saved changes to your object and transitioned, "
                    + "but post-transition events failed."));
            assertTrue(e.getMessage().contains("The following objects were created/updated successfully"));
            assertTrue(e.getMessage().contains("The following ids were deleted"));
        }
    }

    @Test
    public void dnpContextTest() {
        TLDBClientRxImpl client1 = new TLDBClientRxImpl(delegator);
        client1.setContext(new MockDnpContextRx());
        DnpContextRx context1 = Whitebox.getInternalState(client1, "dnpContext");
        assertNotNull(context1);

        TLDBClientRxImpl client2 = new TLDBClientRxImpl(delegator);
        client2.setContext(new MockDnpContextRx());
        DnpContextRx context2 = Whitebox.getInternalState(client2, "dnpContext");
        assertNotNull(context2);

        assertNotEquals(context1, context2);
    }

    @Test
    public void dnpContextUserIdTest() throws Exception {
        // client without dnp context
        TLDBClientRxImpl client1 = new TLDBClientRxImpl(delegator);
        assertNull(Whitebox.invokeMethod(client1, "getUserId"));

        // mock owner id
        String userId = Guid.type1();
        DnpContextRx dnpContextRx = mockUserId(userId);
        // client with dnp context
        TLDBClientRxImpl client2 = new TLDBClientRxImpl(delegator);
        client2.setContext(dnpContextRx);
        assertEquals(userId, Whitebox.invokeMethod(client2, "getUserId"));
    }

    @Test
    public void dnpContextOwnerIdTest() throws Exception {
        // client without dnp context
        TLDBClientRxImpl client1 = new TLDBClientRxImpl(delegator);
        assertNull(Whitebox.invokeMethod(client1, "getOwnerId"));

        // mock owner id
        String ownerId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContextRx dnpContextRx = mockOwnerId(ownerId, appName);
        // client with dnp context
        TLDBClientRxImpl client2 = new TLDBClientRxImpl(delegator);
        client2.setContext(dnpContextRx);
        assertEquals(ownerId, Whitebox.invokeMethod(client2, "getOwnerId"));
    }

    @Test
    public void dnpContextContextualOwnerIdTest() throws Exception {
        // client without dnp context
        TLDBClientRxImpl client1 = new TLDBClientRxImpl(delegator);
        assertNull(Whitebox.invokeMethod(client1, "getContextualOwnerId"));

        // mock owner id
        String ownerId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContextRx dnpContextRx = mockContextualOwnerId(ownerId);
        // client with dnp context
        TLDBClientRxImpl client2 = new TLDBClientRxImpl(delegator);
        client2.setContext(dnpContextRx);
        assertEquals(ownerId, Whitebox.invokeMethod(client2, "getContextualOwnerId"));
    }

    @Test
    public void dnpContextProcessNetworkIdTest() throws Exception {
        // client without dnp context
        TLDBClientRxImpl client1 = new TLDBClientRxImpl(delegator);
        assertNull(Whitebox.invokeMethod(client1, "getProcessNetworkId"));

        // mock owner id
        String processNetworkId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContextRx dnpContextRx = mockProcessNetworkId(processNetworkId, appName);
        // client with dnp context
        TLDBClientRxImpl client2 = new TLDBClientRxImpl(delegator);
        client2.setContext(dnpContextRx);
        assertEquals(processNetworkId, Whitebox.invokeMethod(client2, "getProcessNetworkId"));
    }

    @Test
    public void contextMembershipTest() throws Exception {
        // client without dnp context
        TLDBClientRxImpl client1 = new TLDBClientRxImpl(delegator);
        assertEquals(Sets.newHashSet(), Whitebox.invokeMethod(client1, "getRequesterMemberships"));

        // mock owner id
        String ownerId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContextRx dnpContextRx = mockOwnerId(ownerId, appName);
        // request as owner
        TLAuthzTokenClient tokenClient = mockMemberships(ownerId, appName, Sets.newHashSet(ownerId));
        TLDBClientRxImpl client2 = new TLDBClientRxImpl(delegator);
        client2.setContext(dnpContextRx);
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(ownerId), Whitebox.invokeMethod(client2, "getRequesterMemberships"));

        // multiple partners
        String nwkNodeId1 = Guid.type1();
        String nwkNodeId2 = Guid.type1();
        tokenClient = mockMemberships(ownerId, appName, Sets.newHashSet(nwkNodeId1, nwkNodeId2));
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(nwkNodeId1, nwkNodeId2), Whitebox.invokeMethod(client2, "getRequesterMemberships"));

        // no membership
        tokenClient = mockMemberships(ownerId, appName, Sets.newHashSet());
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(), Whitebox.invokeMethod(client2, "getRequesterMemberships"));
    }

    @Test
    public void contextLinkingTest() throws Exception {
        TLDBClientRxImpl client = new TLDBClientRxImpl(delegator);
        client.setAccessControlContext(null, true, Set.of("xde:screen"));
        assertTrue(Whitebox.invokeMethod(client, "isLinking"));
        assertEquals(Set.of("xde:screen"), Whitebox.invokeMethod(client, "getLinkingOff"));
        client.setAccessControlContext(null, false, null);
        assertFalse(Whitebox.invokeMethod(client, "isLinking"));
        assertNull(Whitebox.invokeMethod(client, "getLinkingOff"));
    }

    @Test
    public void saveManyWithWorkflowOnePostTransitionNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
            .thenReturn(Completable.complete());

        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));

        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionActionsV1.class),
            eq(WorkflowManagerGetTransitionActionsResponseV1.class))).thenReturn(mockGetTransitionActionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
            true));

        when(dnpContext.transport().events().sendTransition(any()))
            .thenReturn(Single.just(new CommonTransitionResponseV1()
                    .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data()
                        .withIsTransitionSuccess(true))),
                Single.just(new CommonTransitionResponseV1()
                    .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data()
                        .withIsTransitionSuccess(false))));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", "newSub2"));
        try {
            clientRx.saveMany(jsons, mockWriteContext()).blockingGet();
            fail("Failed. Should not reach this.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("456: " + TLDatabaseRxNegativeTestImp.TRANSITION_FAILED));
        }
        verify(dnpContext.transport().events(), times(2)).sendCondition(any());
        verify(internalTLDB, times(1)).saveMany(any(), any());
        verify(dnpContext.transport().events(), times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(), times(2)).publishFact(anyString(), any());
    }

    @Test
    public void saveManyWithWorkflowMultiplePostTransitionsNegativeTest() {
        doReturn(Single.just(TLDBTestUtils.getBatchInsertWriteResult())).when(internalTLDB).saveMany(any(),any());

        com.tracelink.wv.client.result.ReadResult result1 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState1", "originalSub1"));
        com.tracelink.wv.client.result.ReadResult result2 = TLDBTestUtils
            .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState2", "originalSub2"));
        doReturn(Single.just(result1), Single.just(result2)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
            .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(false));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
            .thenReturn(Completable.complete());

        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyList()))
                .thenReturn(Single.just(Map.of("workflow:object:v1", "mockSubWorkflowId",
                        "owner:type:v1", "mockSubWorkflowId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                                "baseDisplayName", "subDisplayName"))),
                        Single.just(List.of(new WorkflowState("TestSecondState2", "newSub2",
                                "baseDisplayName2", "subDisplayName2"))));
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(dnpContext.transport().events().send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionActionsV1.class),
            eq(WorkflowManagerGetTransitionActionsResponseV1.class))).thenReturn(mockGetTransitionActionSnippetResponse());
        when(dnpContext.javaScript().execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(
            true));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        List<String> jsons = new ArrayList<>();
        jsons.add(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"));
        jsons.add(TLDBTestUtils.jsonWithState2("TestSecondState2", "newSub2"));
        try {
            clientRx.saveMany(jsons, mockWriteContext()).blockingGet();
            fail("Failed. Should not reach this.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("123: " + TLDatabaseRxNegativeTestImp.TRANSITION_FAILED + ", "
                + "456: " + TLDatabaseRxNegativeTestImp.TRANSITION_FAILED));
        }
        verify(dnpContext.transport().events(), times(2)).sendCondition(any());
        verify(internalTLDB, times(1)).saveMany(any(), any());
        verify(dnpContext.transport().events(), times(2)).sendTransition(any());
        verify(dnpContext.transport().messages(), times(2)).publishFact(anyString(), any());
    }

    @Test
    public void testInsertWithWorkflowProcessing_noConditionSnippets() {
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        when(dnpContext.transport().events()
                .sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any())).thenReturn(Completable.complete());
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
        when(dnpContext.transport().events().send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionConditionsV2.class),
                eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockEmptyConditionSnippet());
        when(dnpContext.transport().events().send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionActionsV1.class),
                eq(WorkflowManagerGetTransitionActionsResponseV1.class))).thenReturn(mockEmptyTransitionActionSnippet());
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        WriteResult actualResult = clientRx
                .insertOne(TLDBTestUtils.jsonWithState("", ""), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.javaScript(), never()).execute(anyString(), anyString(), any(), any());
    }

    @Test
    public void testSaveWithWorkflowProcessing_noTransitionActionSnippet() {
        doReturn(Single.just(TLDBTestUtils.getSingleWriteResult())).when(internalTLDB).saveMany(any(),any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(TLDBTestUtils.getSingleWriteResult(), true);

        com.tracelink.wv.client.result.ReadResult result = TLDBTestUtils
                .getMockInternalReadResult(TLDBTestUtils.jsonWithState("TestInitialState", "originalSub"));
        doReturn(Single.just(result)).when(internalTLDB).getOne(any(), any());
        CommonConditionResponseV1 response = new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true));
        WriteContext mockContext = mockWriteContext();
        CommonTransitionResponseV1 response2 = new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true));
        when(dnpContext.transport().events().sendCondition(any())).thenReturn(Single.just(response));
        when(dnpContext.transport().events().sendTransition(any())).thenReturn(Single.just(response2));
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("TestSecondState", "newSub",
                        "baseDisplayName", "subDisplayName"))));
        when(dnpContext.transport().events().send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionConditionsV2.class),
                eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockEmptyConditionSnippet());
        when(dnpContext.transport().events().send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionActionsV1.class),
                eq(WorkflowManagerGetTransitionActionsResponseV1.class))).thenReturn(mockEmptyTransitionActionSnippet());
        when(routeEntryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(routeEntryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        WriteResult actualResult = clientRx.saveOne(TLDBTestUtils.jsonWithState("TestSecondState", "newSub"), mockContext).blockingGet();

        assertEquals(expectedResult, actualResult);

        verify(dnpContext.javaScript(), never()).execute(anyString(), anyString(), any(), any());
    }

    private DnpContextRx mockUserId(String userId) {
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.userId()).thenReturn(userId);
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        DnpContextRx dnpContextRx = mock(DnpContextRx.class);
        when(dnpContextRx.headers()).thenReturn(headers);
        return dnpContextRx;
    }

    private DnpContextRx mockOwnerId(String ownerId, String appName) {
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.ownerId()).thenReturn(ownerId);
        when(eventHeaders.appName()).thenReturn(appName);
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        DnpContextRx dnpContextRx = mock(DnpContextRx.class);
        when(dnpContextRx.headers()).thenReturn(headers);
        return dnpContextRx;
    }

    private DnpContextRx mockContextualOwnerId(String contextualOwnerId) {
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.contextualOwner()).thenReturn(contextualOwnerId);
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        DnpContextRx dnpContextRx = mock(DnpContextRx.class);
        when(dnpContextRx.headers()).thenReturn(headers);
        return dnpContextRx;
    }

    private DnpContextRx mockProcessNetworkId(String processNetworkId, String appName) {
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.processNetworkId()).thenReturn(processNetworkId);
        when(eventHeaders.appName()).thenReturn(appName);
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        DnpContextRx dnpContextRx = mock(DnpContextRx.class);
        when(dnpContextRx.headers()).thenReturn(headers);
        return dnpContextRx;
    }

    private TLAuthzTokenClient mockMemberships(String appOwnerId, String appName, Set<String> memberships) {
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tokenClient.getMembershipNetworkNodeId(appOwnerId, appName)).thenReturn(memberships);
        return tokenClient;
    }

    private Single<WorkflowManagerGetTransitionConditionsResponseV1> mockGetConditionSnippetResponse() {
        List<CodeSnippetTypeDefinition> snippets = new ArrayList<>();
        snippets.add(new CodeSnippetTypeDefinition().withCodeSnippet("mockSnippet"));
        return Single.just(new WorkflowManagerGetTransitionConditionsResponseV1()
                .withData(new GetTransitionConditionsResponseData()
                        .withCustomTransitionConditionSnippets(snippets)));
    }

    private Single<WorkflowManagerGetTransitionConditionsResponseV1> mockEmptyConditionSnippet() {
        List<CodeSnippetTypeDefinition> snippets = new ArrayList<>();
        snippets.add(new CodeSnippetTypeDefinition().withCodeSnippet(""));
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

    private Single<WorkflowManagerGetTransitionActionsResponseV1> mockEmptyTransitionActionSnippet() {
        List<com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.CodeSnippetTypeDefinition> snippets = new ArrayList<>();
        snippets.add(new com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.CodeSnippetTypeDefinition()
                .withCodeSnippet(""));
        return Single.just(new WorkflowManagerGetTransitionActionsResponseV1()
                .withData(new ActionGetTransitionActionsResponseData().withCustomTransitionActionSnippets(snippets)));
    }

    private Single<String> mockJavascriptResponse(boolean success) {
        return Single.just(Boolean.toString(success));
    }

    @Test
    public void publishFactsTest() {
        createMockContextPack();
        Completable completable = Completable.timer(100, TimeUnit.MILLISECONDS);
        when(dnpContext.transport().messages().publishFact(anyString(), any())).thenReturn(completable);

        clientRx.publishFactMessage(contextPack)
                .test()
                .assertSubscribed()
                .assertComplete()
                .assertValue(contextPack);
        verify(dnpContext.transport().messages(), times(12)).publishFact(anyString(), any());
    }

    @Test
    public void publishFactsFailureTest() {
        createMockContextPack();
        DatameshPipelineManagerDataMeshFactV6 failingFact = new DatameshPipelineManagerDataMeshFactV6().withId(UUID.randomUUID().toString());
        PipelineRequestContext failingContext = new PipelineRequestContext();
        failingContext.setDataMeshFactMessage(failingFact);
        contextPack.getPipelineRequestContextList().set(5, failingContext);

        Completable completable = Completable.timer(100, TimeUnit.MILLISECONDS);
        when(dnpContext.transport().messages().publishFact(anyString(), any())).thenReturn(completable);
        when(dnpContext.transport().messages().publishFact(ProcessChainUtils.DATAMESH_FACT_MESSAGE_TYPE, failingFact))
                .thenReturn(Completable.error(new RuntimeException("Test exception")));

        clientRx.publishFactMessage(contextPack)
                .test()
                .assertSubscribed()
                .assertError(BadRequestException.class);
    }

    private void createMockContextPack() {
        if (contextPack != null) {
            return;
        }
        contextPack = new PipelineRequestContextPack();
        DatameshPipelineManagerDataMeshFactV6 factv4 = new DatameshPipelineManagerDataMeshFactV6()
                .withId(UUID.randomUUID().toString());
        List<PipelineRequestContext> list = new ArrayList<>();
        PipelineRequestContext context1 = new PipelineRequestContext();
        context1.setDataMeshFactMessage(factv4);
        PipelineRequestContext context2 = new PipelineRequestContext();
        context2.setDataMeshFactMessage(factv4);
        PipelineRequestContext context3 = new PipelineRequestContext();
        context3.setDataMeshFactMessage(factv4);
        PipelineRequestContext context4 = new PipelineRequestContext();
        context4.setDataMeshFactMessage(factv4);
        PipelineRequestContext context5 = new PipelineRequestContext();
        context5.setDataMeshFactMessage(factv4);
        PipelineRequestContext context6 = new PipelineRequestContext();
        context6.setDataMeshFactMessage(factv4);
        PipelineRequestContext context7 = new PipelineRequestContext();
        context7.setDataMeshFactMessage(factv4);
        PipelineRequestContext context8 = new PipelineRequestContext();
        context8.setDataMeshFactMessage(factv4);
        PipelineRequestContext context9 = new PipelineRequestContext();
        context9.setDataMeshFactMessage(factv4);
        PipelineRequestContext context10 = new PipelineRequestContext();
        context10.setDataMeshFactMessage(factv4);
        PipelineRequestContext context11 = new PipelineRequestContext();
        context11.setDataMeshFactMessage(factv4);
        PipelineRequestContext context12 = new PipelineRequestContext();
        context12.setDataMeshFactMessage(factv4);
        list.add(context1);
        list.add(context2);
        list.add(context3);
        list.add(context4);
        list.add(context5);
        list.add(context6);
        list.add(context7);
        list.add(context8);
        list.add(context9);
        list.add(context10);
        list.add(context11);
        list.add(context12);
        contextPack.setPipelineRequestContextList(list);
        contextPack.setContextLogger(logger);
    }
}
