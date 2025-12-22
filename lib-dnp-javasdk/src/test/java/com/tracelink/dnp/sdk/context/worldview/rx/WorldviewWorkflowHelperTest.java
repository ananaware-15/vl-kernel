/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.WorkflowUtils.WorkflowState;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.workflow.SubWorkflowData;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.TransitionPostActionStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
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
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.Facet;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.context.worldview.tldb.result.Metadata;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.WorkflowProcessingException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionresponsev1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.actionretrieveworkflowresponsev5.WorkflowManagerActionRetrieveWorkflowResponseV5;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.ActionGetTransitionActionsResponseData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.WorkflowManagerGetTransitionActionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.CodeSnippetTypeDefinition;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.GetTransitionConditionsResponseData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.WorkflowManagerGetTransitionConditionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsv2.WorkflowManagerGetTransitionConditionsV2;
import com.tracelink.dnp.pojos.workflowmanager.rebuildcachemessagev1.WorkflowManagerRebuildCacheMessageV1;
import com.tracelink.dnp.routemanager.impl.RedisRouteEntryManager;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultImp;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;

import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.HashMap;
import java.util.stream.Collectors;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.RequestCharged;

import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.APP_OWNER_SOLUTION_ASSOCIATION;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.INVALID_TRANSITION;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.RECENTLY_SENT_REBUILD;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.REDIS_REBUILD_FLAG;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.STARTING_DEFAULT_BASE_STATES_DOESNT_HAVE_SUB_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.STARTING_SUB_STATE_NOT_SET;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_CREATE_FAILED;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_ACTIVE_FAIL;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_BTPA_FAILED;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_CTPA_FAILED;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_ERROR_FATAL_FAIL;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_ERROR_RETRYABLE_FAIL;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_PENDING_START_STATE_FAILED;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_SUCCESS_FAIL;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_WORKFLOW_UPDATE_WORKFLOW_STATE_FAILED;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.WORKFLOW_DIRECTORY_KEY_NOT_FOUND;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.WORKFLOW_ROUTING_HASH;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.isTransactionWorkflow;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.removeTransactionProcessingFieldsUpdateIntoS3;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.validateTransactionWorkflow;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

/**
 * Test Class for TLDB Workflow Helper methods.
 *
 * Created on 01FEB2021
 * @author mmei
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({DnpContextRx.class, TLDBClientRxImpl.class, WorkflowUtils.class, S3ClientRxImpl.class, Schedulers.class, RedisRouteEntryManager.class})
public class WorldviewWorkflowHelperTest {

    private static DnpContextRx context;
    private static WorldviewClientRx worldview;
    private static TLDBClientRxImpl tldb;
    private static S3ClientRxImpl s3Client;
    private static TLS3ClientRxImpl tls3ClientRx;
    private final S3ClientRx s3ClientRx = mock(S3ClientRx.class);
    private static EventClientRx eventClient;
    private static Headers headers;
    private static EventHeaders eventHeaders;
    private static TransportClientRx transport;
    private static EventClientRx events;
    private static JavaScriptClientRx javascript;
    private static MessageClientRx messages;
    private static SolutionClient solution;
    private static RedisClient redisClient;
    private static TLRedisClient tlRedisClient;
    private static InstanceCacheClient cacheClient;
    private static ContextCache cache;
    private static ContextLogger contextLogger;
    private static String subWorkflowId;
    private static final String CONTEXTUAL_OWNER = "mockContextualOwnerId";
    private static final String APP_NAME = "mockApplicationName";
    private static RedisRouteEntryManager entryManager;

    @BeforeClass
    public static void beforeClass() {
        TestUtils.setupThreading();
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", WorldviewWorkflowHelperTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterClass() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", WorldviewWorkflowHelperTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        context = spy(DnpContextRx.class);
        contextLogger = UnitTestUtils.createUnitTestLogger(getClass());
        when(context.log()).thenReturn(contextLogger);
        headers = mock(Headers.class);
        when(context.headers()).thenReturn(headers);
        transport = mock(TransportClientRx.class);
        when(context.transport()).thenReturn(transport);
        eventClient = mock(EventClientRx.class);
        events = mock(EventClientRx.class);
        when(transport.events()).thenReturn(events);
        eventHeaders = mock(EventHeaders.class);
        when(headers.event()).thenReturn(eventHeaders);
        when(eventHeaders.contextualOwner()).thenReturn(GlobalConstants.PROMETHEUS_OWNER_ID);
        when(eventHeaders.dataSpace()).thenReturn("default");
        when(eventHeaders.appName()).thenReturn(APP_NAME);
        worldview = mock(WorldviewClientRx.class);
        when(context.worldview()).thenReturn(worldview);
        when(worldview.tldb()).thenReturn(tldb);
        tldb = spy(new TLDBClientRxImpl(TLDBDelegator.builder().withAppName("TLDBWorkflowHelperTest").build()));
        s3Client = mock(S3ClientRxImpl.class);
        when(worldview.s3()).thenReturn(s3Client);
        tls3ClientRx = mock(TLS3ClientRxImpl.class);
        when(context.worldview().tls3()).thenReturn(tls3ClientRx);
        javascript = mock(JavaScriptClientRx.class);
        when(context.javaScript()).thenReturn(javascript);
        solution = mock(SolutionClient.class);
        when(context.solution()).thenReturn(solution);
        when(solution.id()).thenReturn("mockSolutionId");
        redisClient = mock(RedisClient.class);
        tlRedisClient = mock(TLRedisClient.class);
        when(redisClient.init()).thenReturn(Single.just(tlRedisClient));
        messages = mock(MessageClientRxImpl.class);
        when(transport.messages()).thenReturn(messages);
        cacheClient = mock(InstanceCacheClient.class);
        cache = mock(ContextCache.class);
        MetricClient dubiousMetrics = mock(MetricClient.class);
        Counter dubiousCounter = mock(Counter.class);
        when(dubiousMetrics.counter(any(), any(), anyList())).thenReturn(dubiousCounter);
        when(context.metric()).thenReturn(dubiousMetrics);
        Timer dubiousTimer = mock(Timer.class);
        when(dubiousMetrics.timer(any(), any())).thenReturn(dubiousTimer);
        when(context.worldview().s3()).thenReturn(s3ClientRx);
        subWorkflowId = "mockSubWorkflowId";
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any())).thenReturn(Single.just(mockWriteResult()));
        when(tlRedisClient.rxGetHashFieldValue(eq(String.join("", "default", APP_OWNER_SOLUTION_ASSOCIATION)),
                eq(String.join("|", APP_NAME, PROMETHEUS_OWNER_ID)), any()))
                .thenReturn(Single.just("mockSolutionId2"));


        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_WORKFLOW_VERSION"), eq(REDIS_REBUILD_FLAG)))
            .thenReturn(Single.just("false"));
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + GlobalConstants.PROMETHEUS_OWNER_ID), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("false"));
        when(events.sendTransition(any())).thenReturn(Single.just(new CommonTransitionResponseV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionresponsev1.Data().withIsTransitionSuccess(true))));
        when(messages.publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class)))
            .thenReturn(Completable.complete());
        when(((MessageClientRxImpl) messages).unpauseTransactionWorkflowInternal(
                any(), anyString(), anyString())).thenReturn(Completable.complete());
        when(messages.publishFact(any(), any())).thenReturn(Completable.complete());
        mockStatic(WorkflowUtils.class);
        entryManager = mock(RedisRouteEntryManager.class);
        PowerMockito.mockStatic(RedisRouteEntryManager.class);
        PowerMockito.when(RedisRouteEntryManager.createRedisRouteEntryManager(any()))
                .thenReturn(entryManager);
        setMocksForDefaultManifestRoutingWithNotFoundError("mockManifestId");
        when(context.instanceCache()).thenReturn(cacheClient);
        when(cacheClient.createCache()).thenReturn(cache);
        when(cacheClient.getCache()).thenReturn(cache);
        doNothing().when(cache).put(any(), any());
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId:module:mockObjectType:v1", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.baseWorkflowBlob(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyString())).thenReturn(Single.just(TLDBTestUtils.subWorkflowBlob()));
    }

    @Test
    public void testValidTransition_noChanges() {
        doReturn(getMockedReadResultBaseState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        WorldviewWorkflowHelper.isValidTransition(context, mockSameJsonObject(), new CommonConditionV1(), tldb.createWorkflowWorldviewAdapter(),
                    redisClient, subWorkflowId, "mockWorkflowVersionId",
                WorldviewWorkflowHelper.getPrimaryKey(mockSameJsonObject()), new WorkflowData())
            .doOnComplete(() ->System.out.println("success: "))
            .doOnError(ex -> System.out.println("error: " + ex))
            .test()
            .assertNoErrors();
    }

    @Test
    public void testValidTransition_baseToBase() {
        doReturn(getMockedReadResultBaseState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("mockNewBaseState1", "displayName"))));
        when(events.send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(events.sendCondition(any(TLObject.class))).thenReturn(mockConditionResponse());
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(entryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        WorldviewWorkflowHelper.isValidTransition(context, mockNewJsonObject1(), new CommonConditionV1(), tldb.createWorkflowWorldviewAdapter(),
                redisClient, subWorkflowId, "mockWorkflowVersionId",
                WorldviewWorkflowHelper.getPrimaryKey(mockSameJsonObject()), new WorkflowData())
            .doOnComplete(() ->System.out.println("success: "))
            .doOnError(ex -> System.out.println("error: " + ex))
            .test()
            .assertNoErrors();
    }

    @Test
    public void testValidTransitionWithManifestRoute_baseToBase() {
        doReturn(getMockedReadResultBaseState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("mockNewBaseState1", "displayName"))));
        when(events.send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionConditionsV2.class),
                eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(events.sendCondition(any(TLObject.class))).thenReturn(mockConditionResponse());
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of("manifestID", CONTEXTUAL_OWNER)));
       when(entryManager.getRouteFQNForAppManifest(anyString(), anyString(), anyString()))
                .thenReturn(Single.just("workflowVersionId"));
        WorldviewWorkflowHelper.isValidTransition(context, mockNewJsonObject1(), new CommonConditionV1(), tldb.createWorkflowWorldviewAdapter(),
                        redisClient, subWorkflowId, "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.getPrimaryKey(mockSameJsonObject()), new WorkflowData())
                .doOnComplete(() ->System.out.println("success: "))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testValidTransition_baseToSub() {
        doReturn(getMockedReadResultBaseState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("mockNewBaseState1",
                        "mockNewSubState1", "baseDisplayName", "subDisplayName"))));
        when(events.send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(events.sendCondition(any(TLObject.class))).thenReturn(mockConditionResponse());
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(entryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));
        WorldviewWorkflowHelper.isValidTransition(context, mockNewJsonObject2(), new CommonConditionV1(), tldb.createWorkflowWorldviewAdapter(),
                redisClient, subWorkflowId, "mockWorkflowVersionId",
                WorldviewWorkflowHelper.getPrimaryKey(mockSameJsonObject()), new WorkflowData())
            .doOnComplete(() ->System.out.println("success: "))
            .doOnError(ex -> System.out.println("error: " + ex))
            .test()
            .assertNoErrors();
    }

    @Test
    public void testValidTransition_subToSub() {
        doReturn(getMockedReadResultSubState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("mockNewBaseState1",
                        "mockNewSubState1", "baseDisplayName", "baseDisplayName"))));
        when(events.send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(events.sendCondition(any(TLObject.class))).thenReturn(mockConditionResponse());
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));
        when(entryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));

        WorldviewWorkflowHelper.isValidTransition(context, mockNewJsonObject2(), new CommonConditionV1(), tldb.createWorkflowWorldviewAdapter(),
                redisClient, subWorkflowId, "mockWorkflowVersionId",
                WorldviewWorkflowHelper.getPrimaryKey(mockSameJsonObject()), new WorkflowData())
            .doOnComplete(() ->System.out.println("success: "))
            .doOnError(ex -> System.out.println("error: " + ex))
            .test()
            .assertNoErrors();
    }

    @Test
    public void testValidTransition_subToBase() {
        doReturn(getMockedReadResultSubState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("mockNewBaseState1", "displayName"))));
        when(events.send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionConditionsV2.class),
                eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(
                mockGetConditionSnippetResponse());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(events.sendCondition(any(TLObject.class))).thenReturn(mockConditionResponse());
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));        when(entryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));
        WorldviewWorkflowHelper.isValidTransition(context, mockNewJsonObject1(), new CommonConditionV1(), tldb.createWorkflowWorldviewAdapter(),
                redisClient, subWorkflowId, "mockWorkflowVersionId",
                WorldviewWorkflowHelper.getPrimaryKey(mockSameJsonObject()), new WorkflowData())
                .doOnComplete(() -> System.out.println("success: "))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testWorkflowSuspended() {
        doReturn(getMockedReadResultSubState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("mockNewBaseState1", "displayName"))));
        when(events.send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(events.sendCondition(any(TLObject.class))).thenReturn(mockConditionResponse());
        when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + GlobalConstants.PROMETHEUS_OWNER_ID), eq(REDIS_REBUILD_FLAG)))
                .thenReturn(Single.just("true"));
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));        when(entryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));
        WorldviewWorkflowHelper.isValidTransition(context, mockNewJsonObject1(), new CommonConditionV1(), tldb.createWorkflowWorldviewAdapter(),
                redisClient, subWorkflowId, "mockWorkflowVersionId",
                WorldviewWorkflowHelper.getPrimaryKey(mockSameJsonObject()), new WorkflowData())
            .doOnComplete(() ->System.out.println("success: "))
            .doOnError(ex -> System.out.println("error: " + ex))
            .test()
            .assertFailure(err -> err.getMessage().contains("Workflow Processing Suspended"));
        verify(messages, times(0)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
    }

    @Test
    public void testWorkflowSuspended_failedToHitRedis() {
        doReturn(getMockedReadResultSubState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("mockNewBaseState1", "displayName"))));
        when(events.send(anyString(), anyString(),
            any(WorkflowManagerGetTransitionConditionsV2.class),
            eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(events.sendCondition(any(TLObject.class))).thenReturn(mockConditionResponse());
        PowerMockito.when(redisClient.rxGetHashFieldValue(eq(WORKFLOW_ROUTING_HASH + GlobalConstants.PROMETHEUS_OWNER_ID), eq(REDIS_REBUILD_FLAG)))
            .thenReturn(Single.error(new InternalServerErrorException("error")));
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(PROMETHEUS_OWNER_ID, EMPTY)));        when(entryManager.getDefaultManifestForApp(anyString())).thenReturn(Single.just(EMPTY));
        WorldviewWorkflowHelper.isValidTransition(context, mockNewJsonObject1(), new CommonConditionV1(), tldb.createWorkflowWorldviewAdapter(),
                redisClient, subWorkflowId, "mockWorkflowVersionId",
                WorldviewWorkflowHelper.getPrimaryKey(mockSameJsonObject()), new WorkflowData())
            .doOnComplete(() -> System.out.println("success: "))
            .doOnError(ex -> System.out.println("error: " + ex))
            .test()
            .assertFailure(err -> err.getMessage().contains("Workflow Processing Suspended"));
        verify(messages, times(1)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
    }

    @Test
    public void testRecentRebuild() {
        doReturn(getMockedReadResultBaseState()).when(tldb).getOne(anyString(), any(ReadContext.class));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId:module:mockObjectType:v1", "mockWorkflowVersionId")));
        when(WorkflowUtils.getNextStates(any(DnpContextRx.class), any(WorkflowData.class), any(WorkflowState.class), anyString()))
                .thenReturn(Single.just(List.of(new WorkflowState("mockNewBaseState1", "displayName"))));
        when(events.send(anyString(), anyString(),
                any(WorkflowManagerGetTransitionConditionsV2.class),
                eq(WorkflowManagerGetTransitionConditionsResponseV1.class))).thenReturn(mockGetConditionSnippetResponse());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(mockJavascriptResponse(true));
        when(events.sendCondition(any(TLObject.class))).thenReturn(mockConditionResponse());

        when(cache.get(RECENTLY_SENT_REBUILD)).thenReturn(true);

        WorldviewWorkflowHelper.workflowVersionExistsInRedis(context, redisClient, mockNewJsonObject1().toString())
                .doOnSuccess(res -> System.out.println("success: " + res))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains("Workflow rebuild already triggered, wait 30 seconds"));
        verify(messages, times(0)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
    }

    @Test
    public void testRecentRebuildFalse() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId:module:mockObjectType:v1", "mockWorkflowVersionId")));
        WorldviewWorkflowHelper.workflowVersionExistsInRedis(context, redisClient, mockNewJsonObject1().toString())
                .doOnSuccess(res -> System.out.println("success: " + res))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains("Workflow Processing Suspended"));
        verify(messages, times(1)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
    }

    @Test
    public void testFetchWorkflowVersionIdFromCurrentManifestRouteTable() {
        setMocksForCurrentManifestRoutingReturnWorkflowVersion("mockCurrentManifestId", "mockWorkflowVersion");
        WorldviewWorkflowHelper.workflowVersionExistsInRedis(context, redisClient, "test-workflow:tlqeStaticBaseWorkflow")
                .doOnSuccess(res -> System.out.println("success: " + res))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x ->
                        "mockWorkflowVersion".equals(x.getLeft()) &&
                                "00000000-0000-0000-0000-000000000000".equals(x.getRight())
                );

        verify(messages, times(0)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
        verify(redisClient, times(0)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                anyList());
    }

    @Test
    public void testFetchWorkflowVersionIdFallBackToOldTableWhenManifestIdIsEmpty() {
        setMocksForCurrentManifestRoutingReturnWorkflowVersion("", "");
        setMocksForDefaultManifestRoutingReturnWorkflowVersion("", "");
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("00000000-0000-0000-0000-000000000000:test-workflow:tlqeStaticBaseWorkflow", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        WorldviewWorkflowHelper.workflowVersionExistsInRedis(context, redisClient, "test-workflow:tlqeStaticBaseWorkflow")
                .doOnSuccess(res -> System.out.println("success: " + res))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x ->
                        "mockWorkflowVersionId".equals(x.getLeft()) &&
                                "00000000-0000-0000-0000-000000000000".equals(x.getRight())
                );

        verify(messages, times(0)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                anyList());
    }

    @Test
    public void testFetchWorkflowVersionIdFromDefaultManifestRouteTable() {
        setMocksForDefaultManifestRoutingReturnWorkflowVersion("mockDefaultManifestId", "mockWorkflowVersion");
        WorldviewWorkflowHelper.workflowVersionExistsInRedis(context, redisClient, "test-workflow:tlqeStaticBaseWorkflow")
                .doOnSuccess(res -> System.out.println("success: " + res))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x ->
                        "mockWorkflowVersion".equals(x.getLeft()) &&
                                "00000000-0000-0000-0000-000000000000".equals(x.getRight())
                );

        verify(messages, times(0)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
        verify(redisClient, times(0)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                anyList());
    }

    @Test
    public void testFetchWorkflowVersionIdEmptyFromManifetRoutesTable() {
        setMocksForDefaultManifestRoutingReturnWorkflowVersion("mockDefaultManifestId", "");
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("00000000-0000-0000-0000-000000000000:test-workflow:tlqeStaticBaseWorkflow", "mockWorkflowVersionId", REDIS_REBUILD_FLAG, "false")));
        WorldviewWorkflowHelper.workflowVersionExistsInRedis(context, redisClient, "test-workflow:tlqeStaticBaseWorkflow")
                .doOnSuccess(res -> System.out.println("success: " + res))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x ->
                        "mockWorkflowVersionId".equals(x.getLeft()) &&
                                "00000000-0000-0000-0000-000000000000".equals(x.getRight())
                );

        verify(messages, times(0)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                anyList());
    }

    @Test
    public void testFetchWorkflowVersionIdWithFallBackToOldTable() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("00000000-0000-0000-0000-000000000000:test-workflow:tlqeStaticBaseWorkflow", "mockWorkflowVersionId", REDIS_REBUILD_FLAG, "false")));
        WorldviewWorkflowHelper.workflowVersionExistsInRedis(context, redisClient, "test-workflow:tlqeStaticBaseWorkflow")
                .doOnSuccess(res -> System.out.println("success: " + res))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x ->
                        "mockWorkflowVersionId".equals(x.getLeft()) &&
                                "00000000-0000-0000-0000-000000000000".equals(x.getRight())
                );

        verify(messages, times(0)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                anyList());
    }

    @Test
    public void testFetchWorkflowVersionIdWithFallBackToOldTablePrometheous() {
        when(eventHeaders.contextualOwner()).thenReturn("nonPrometheousId");
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("nonPrometheousId:test-workflow:tlqeStaticBaseWorkflow", "")))
                .thenReturn(Single.just(Map.of("00000000-0000-0000-0000-000000000000:test-workflow:tlqeStaticBaseWorkflow", "mockWorkflowVersionId", REDIS_REBUILD_FLAG, "false")));
        WorldviewWorkflowHelper.workflowVersionExistsInRedis(context, redisClient, "test-workflow:tlqeStaticBaseWorkflow")
                .doOnSuccess(res -> System.out.println("success: " + res))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x ->
                        "mockWorkflowVersionId".equals(x.getLeft()) &&
                                "00000000-0000-0000-0000-000000000000".equals(x.getRight())
                );

        verify(messages, times(0)).publishFact(anyString(), any(WorkflowManagerRebuildCacheMessageV1.class));
        verify(redisClient, times(2)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_defaultBaseAndSubStateFound() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlobWithDefaultState(), TLDBTestUtils.subWorkflowBlobWithDefaultStartState());

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertValue(x -> StringUtils.contains(x, "firstState"))
                .assertValue(x -> StringUtils.contains(x, "1"));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_defaultStartSubStateNotPresentRedis() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlobWithDefaultState(), TLDBTestUtils.subWorkflowBlobWithDefaultStartSubStateNotPresent());

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(error -> error.getMessage().contains(STARTING_DEFAULT_BASE_STATES_DOESNT_HAVE_SUB_STATE));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_defaultBaseStateFound() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "",
                TLDBTestUtils.baseWorkflowBlobWithDefaultState(), "");

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertValue(json -> json.contains("\"currentBaseState\":\"firstState\""))
                .assertValue(json -> !json.contains("\"currentSubState\""));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(0)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_SingleBaseStateFoundWithoutIsDefault() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlob(), TLDBTestUtils.subWorkflowBlobWithDefaultStartState());

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStatesSingleBaseMultipleSubStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertValue(json -> json.contains("\"currentBaseState\":\"firstState\""))
                .assertValue(json -> json.contains("\"currentSubState\":\"1\""));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_SingleSubStateWithoutDefault() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlobWithDefaultState(), TLDBTestUtils.subWorkflowBlobSingleSubStateWithoutDefaultStartState());

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStatesSingleBaseMultipleSubStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertValue(json -> json.contains("\"currentBaseState\":\"firstState\""))
                .assertValue(json -> json.contains("\"currentSubState\":\"1\""));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_subStateNotFromBaseState() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlobWithDefaultState(), TLDBTestUtils.subWorkflowBlobWithDefaultStartStateNotFromBaseState());

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertValue(x -> StringUtils.contains(x, "firstState"))
                .assertValue(json -> !json.contains("\"currentSubState\""));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_multipleBaseSatesDefaultSubState() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlobMultipleStartingBaseStates(), TLDBTestUtils.subWorkflowBlobWithDefaultStartState());

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertValue(x -> StringUtils.contains(x, "firstState"))
                .assertValue(x -> StringUtils.contains(x, "1"));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_multipleBaseStartSatesMultipleSubStartingState() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlobMultipleStartingBaseStates(), TLDBTestUtils.subWorkflowBlobWithNoDefaultStartSubState());

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(error -> error.getMessage().contains(STARTING_DEFAULT_BASE_STATES_DOESNT_HAVE_SUB_STATE));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_NoDefaultSubState() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlobWithDefaultState(), TLDBTestUtils.subWorkflowBlobWithNoDefaultStartSubState());

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(error -> error.getMessage().contains(STARTING_DEFAULT_BASE_STATES_DOESNT_HAVE_SUB_STATE));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_baseStateNotPopulated() {
        mockRedisWithWorkflowAndSubworkflowData("mockWorkflowVersionId", "mockSubWorkflowId",
                TLDBTestUtils.baseWorkflowBlobMultipleStartingBaseStates(), TLDBTestUtils.subWorkflowBlob());
        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockJsonObject(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(STARTING_SUB_STATE_NOT_SET));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
    }

    @Test
    public void testPopulateStartingState_multipleStates_baseStatePopulated() {
        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockNewJsonObject3(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertValue(x -> StringUtils.contains(x, "startingBase1"));
    }

    @Test
    public void testPopulateStartingState_multipleStates_baseStatePopulated_noMatch() {
        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockNewJsonObject1(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(INVALID_TRANSITION));

        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockNewJsonObject5(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(INVALID_TRANSITION));
    }

    @Test
    public void testPopulateStartingState_multipleStates_baseStateAndSubStatePopulated() {
        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockNewJsonObject4(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertValue(x -> StringUtils.contains(x, "startingBase3"))
                .assertValue(x -> StringUtils.contains(x, "startingSub1"));
    }

    @Test
    public void testPopulateStartingState_multipleStates_baseStateAndSubStatePopulated_noMatch() {
        WorldviewWorkflowHelper.populateStartingState_multipleStates(context, mockNewJsonObject2(),
                        mockBlankCondition(), mockStartingStates(), "mockWorkflowVersionId", "mockSubWorkflowId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(INVALID_TRANSITION));
    }

    @Test
    public void testGetSubWorkflowAndVersionAndOwner_nonWorkflowObject() {
        WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(context, mockJsonObject(), redisClient, false)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x -> null == x.getLeft());
    }

    @Test
    public void testGetSubWorkflowAndVersionAndOwner_baseSolutionSubWorkflow() {
        when(eventHeaders.contextualOwner()).thenReturn(CONTEXTUAL_OWNER);
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of(CONTEXTUAL_OWNER + ":" + APP_NAME + ":mockObjectType", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                        WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)),
                anyList()))
                .thenReturn(Single.just(Map.of(WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(String.join(":",
                        WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)), anyString()))
                .thenReturn(Single.just("subWorkflow"));
        when(tlRedisClient.rxGetHashFieldValue(eq(String.join("", "default", APP_OWNER_SOLUTION_ASSOCIATION)),
                eq(String.join("|", APP_NAME, CONTEXTUAL_OWNER)), any()))
                .thenReturn(Single.just("mockSolutionId"));

        WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(context, mockNewJsonObject6(), redisClient, false)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x -> StringUtils.equals("subWorkflow", x.getLeft()));
    }

    @Test
    public void testGetSubWorkflowAndVersionAndOwner_customSolutionSubWorkflow() {
        when(eventHeaders.contextualOwner()).thenReturn(CONTEXTUAL_OWNER);
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of(CONTEXTUAL_OWNER + ":" + APP_NAME + ":mockObjectType", "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(String.join(":",
                        WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID)),
                eq(List.of(REDIS_REBUILD_FLAG))))
                .thenReturn(Single.just(Map.of(WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetHashFieldValue(eq(String.join(":",
                        WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DIRECTORY_HASH, CONTEXTUAL_OWNER)), anyString()))
                .thenReturn(Single.just("mockSubWorkflow"));
        when(tlRedisClient.rxGetHashFieldValue(eq(String.join("", "default", APP_OWNER_SOLUTION_ASSOCIATION)),
                eq(String.join("|", APP_NAME, CONTEXTUAL_OWNER)), any()))
                .thenReturn(Single.just("mockSolutionId"));

        WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(context, mockNewJsonObject6(), redisClient, false)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(x -> StringUtils.equals("mockSubWorkflow", x.getLeft()));
    }

    @Test
    public void testDirectoryEntryNotFoundMessageFlow() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of(WORKFLOW_DIRECTORY_KEY_NOT_FOUND, "",
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        WorldviewWorkflowHelper.getWorkflowData(
                context, "Directory key not found", "mockWorkflowVersionId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(data -> Objects.isNull(data.getSubWorkflow()));
    }

    @Test
    public void testBaseWorkflowEndToEndPath() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", "",
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")))
                .thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.baseWorkflowBlob(),
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));;
        when(redisClient.rxGetKey(any(), any()))
                .thenReturn(Single.error(new KeyNotFoundException("Key Not found")));
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        when(context.transport().events()
                .send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(mockResponseSendEvent("baseWorkflow")));
        WorldviewWorkflowHelper.getWorkflowData(
                        context, "", "mockWorkflowVersionId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
        verify(context.transport().events(), times(1))
                .send(anyString(), anyString(), any(), eq(WorkflowManagerActionRetrieveWorkflowResponseV5.class));
        verify(redisClient, times(2)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(2)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        verify(redisClient, times(1)).rxGetKey(anyString(), any());

    }

    @Test
    public void testTimeoutDoesNotTriggerRebuild() {

        when(redisClient.rxGetMultiHashFieldValue(
                eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH), anyList()))
                .thenReturn(Single.error(new com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException(
                        "Timeout performing Redis operation")));

        when(context.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());

        WorldviewWorkflowHelper.getWorkflowData(
                        context, "", "mockWorkflowVersionId", redisClient)
                .test().
                assertError(com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException.class);

        verify(redisClient, times(1)).rxGetMultiHashFieldValue(
                eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH), anyList());

        verify(context.transport().events(), times(0))
                .send(anyString(), anyString(), any(), any(Class.class));
        verify(context.transport().messages(), times(0)).publishFact(anyString(), any());

        verify(redisClient, times(0)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
    }

    @Test
    public void testMissingRebuildFlagTriggersFullRebuild_forBaseWorkflow() {

        String workflowVersionId = "mockWorkflowVersionId";
        String rebuildFlag = WorldviewWorkflowHelper.REDIS_REBUILD_FLAG;
        String redisHash = WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH;

        String exceptionMsg = "Failed to get table key value [" + redisHash + ":" + rebuildFlag + "]";

        when(redisClient.rxGetMultiHashFieldValue(eq(redisHash), anyList()))
                .thenReturn(Single.error(new KeyNotFoundException(exceptionMsg)));

        when(context.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());

        WorldviewWorkflowHelper.getWorkflowData(context, "", workflowVersionId, redisClient)
                .test()
                .assertError(com.tracelink.dnp.api.exceptions.WorkflowProcessingException.class);


        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(redisHash), anyList());
        verify(context.transport().messages(), times(1)).publishFact(anyString(), any());
        verify(context.transport().events(), never()).send(anyString(), anyString(), any(), any(Class.class));
    }

    @Test
    public void testBaseWorkflowReloadDone() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", "",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")))
                .thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.baseWorkflowBlob(),
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));;
        when(redisClient.rxGetKey(any(), any()))
                .thenReturn(Single.just("DONE"));
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        when(context.transport().events()
                .send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(mockResponseSendEvent("baseWorkflow")));
        WorldviewWorkflowHelper.getWorkflowData(
                        context, "", "mockWorkflowVersionId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
        verify(context.transport().events(), times(0))
                .send(anyString(), anyString(), any(), eq(WorkflowManagerActionRetrieveWorkflowResponseV5.class));
        verify(redisClient, times(2)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(0)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        verify(redisClient, times(1)).rxGetKey(anyString(), any());

    }

    @Test
    public void testBaseWorkflowReloadFail() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", "",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")))
                .thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.baseWorkflowBlob(),
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetKey(any(), any()))
                .thenReturn(Single.just("FAILURE"));
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        when(context.transport().events()
                .send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(mockResponseSendEvent("baseWorkflow")));
        WorldviewWorkflowHelper.getWorkflowData(
                        context, "", "mockWorkflowVersionId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains("Workflow Processing Suspended"));
        verify(context.transport().events(), times(0))
                .send(anyString(), anyString(), any(), eq(WorkflowManagerActionRetrieveWorkflowResponseV5.class));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(0)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        verify(redisClient, times(1)).rxGetKey(anyString(), any());

    }

    @Test
    public void testBaseWorkflowInProgressToDone() throws InterruptedException {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", "",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")))
                .thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.baseWorkflowBlob(),
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetKey(any(), any()))
                .thenReturn(Single.just("IN_PROGRESS"))
                .thenReturn(Single.just("DONE"));
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        when(context.transport().events()
                .send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(mockResponseSendEvent("baseWorkflow")));
        WorldviewWorkflowHelper.getWorkflowData(
                        context, "", "mockWorkflowVersionId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .await()
                .assertNoErrors();
        verify(context.transport().events(), times(0))
                .send(anyString(), anyString(), any(), eq(WorkflowManagerActionRetrieveWorkflowResponseV5.class));
        verify(redisClient, times(2)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(0)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        verify(redisClient, times(2)).rxGetKey(anyString(), any());

    }

    @Test
    public void testBaseWorkflowInProgressToFail() throws InterruptedException {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", "",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetKey(any(), any()))
                .thenReturn(Single.just("IN_PROGRESS"))
                .thenReturn(Single.just("IN_PROGRESS"))
                .thenReturn(Single.just("IN_PROGRESS"));
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        when(context.transport().events()
                .send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(mockResponseSendEvent("baseWorkflow")));
        WorldviewWorkflowHelper.getWorkflowData(
                        context, "", "mockWorkflowVersionId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .await()
                .assertError(err -> err.getMessage().contains("Workflow Processing Suspended"));
        verify(context.transport().events(), times(0))
                .send(anyString(), anyString(), any(), eq(WorkflowManagerActionRetrieveWorkflowResponseV5.class));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(0)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        verify(redisClient, times(3)).rxGetKey(anyString(), any());

    }

    @Test
    public void testSubWorkflowDataNotFoundHappyPath() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of(WORKFLOW_DIRECTORY_KEY_NOT_FOUND, "",
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")))
                .thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob(),
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(context.transport().events()
                .send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(mockResponseSendEvent("subWorkflow")));
        when(redisClient.rxGetKey(any(), any()))
                .thenReturn(Single.just(""));
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        WorldviewWorkflowHelper.getWorkflowData(
                        context, "mockSubWorkflowId", "mockWorkflowVersionId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
        verify(context.transport().events(), times(1))
                .send(anyString(), anyString(), any(), eq(WorkflowManagerActionRetrieveWorkflowResponseV5.class));
        verify(redisClient, times(2)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(2)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        verify(redisClient, times(1)).rxGetKey(anyString(), any());
    }

    @Test
    public void testSubWorkflowDataErrorInSendEvent() {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of(WORKFLOW_DIRECTORY_KEY_NOT_FOUND, "",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")))
                .thenReturn(Single.just(Map.of("mockSubWorkflowId", TLDBTestUtils.subWorkflowBlob(),
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(context.transport().events()
                .send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.error(new WorkflowProcessingException("Workflow processing suspended.")));
        when(redisClient.rxGetKey(any(), any()))
                .thenReturn(Single.just(""));
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        WorldviewWorkflowHelper.getWorkflowData(
                        context, "mockSubWorkflowId", "mockWorkflowVersionId", redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains("Workflow Processing Suspended"));
        verify(context.transport().events(), times(1))
                .send(anyString(), anyString(), any(), eq(WorkflowManagerActionRetrieveWorkflowResponseV5.class));
        verify(redisClient, times(1)).rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList());
        verify(redisClient, times(2)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        verify(redisClient, times(1)).rxGetKey(anyString(), any());
    }

    @Test
    public void testTimeoutDoesNotTriggerRebuild_forSubWorkflow() {
        when(redisClient.rxGetMultiHashFieldValue(
                eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH), anyList()))
                .thenReturn(Single.error(new com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException(
                        "Timeout performing Redis operation")));

        when(context.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());

        WorldviewWorkflowHelper.getWorkflowData(
                        context, "mockSubWorkflowId", "mockWorkflowVersionId", redisClient)
                .test()
                .assertError(com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException.class);

        verify(redisClient, times(1)).rxGetMultiHashFieldValue(
                eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH), anyList());

        verify(context.transport().events(), never())
                .send(anyString(), anyString(), any(), any(Class.class));
        verify(context.transport().messages(), never()).publishFact(anyString(), any());
        verify(redisClient, never()).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
    }

    @Test
    public void testNotFoundWithRebuildFlag_InException_TriggersRebuildForSubWorkflow() {
        String subWorkflowId = "mockSubWorkflowId";
        String rebuildFlagName = WorldviewWorkflowHelper.REDIS_REBUILD_FLAG;

        String exceptionMsg = "Failed to get table key value [GLOBAL_SUB_WORKFLOW:" + rebuildFlagName + "]";

        when(redisClient.rxGetMultiHashFieldValue(
                eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH), anyList()))
                .thenReturn(Single.error(new KeyNotFoundException(exceptionMsg)));

        when(context.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Completable.complete());

        WorldviewWorkflowHelper.getWorkflowData(
                        context, subWorkflowId, "mockWorkflowVersionId", redisClient)
                .test()
                .assertError(com.tracelink.dnp.api.exceptions.WorkflowProcessingException.class);

        verify(redisClient, times(1)).rxGetMultiHashFieldValue(
                eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH), anyList());

        verify(context.transport().messages(), times(1)).publishFact(anyString(), any());

        verify(context.transport().events(), never()).send(anyString(), anyString(), any(), any(Class.class));
    }

    @Test
    public void isCustomSolution_proceedsWithBaseWorkflowOnError() {
        String key = String.join("", "default", APP_OWNER_SOLUTION_ASSOCIATION);
        String value = String.join("|", APP_NAME, PROMETHEUS_OWNER_ID);
        when(tlRedisClient.rxGetHashFieldValue(eq(key), eq(value), any()))
                .thenReturn(Single.just("mockSolutionId2"));
        when(eventHeaders.contextualOwner()).thenReturn(CONTEXTUAL_OWNER);

        WorldviewWorkflowHelper.isCustomSolution(context, redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(isCustomSolution -> isCustomSolution);

        when(tlRedisClient.rxGetHashFieldValue(eq(key), eq(value), any()))
                .thenReturn(Single.just("mockSolutionId"));

        WorldviewWorkflowHelper.isCustomSolution(context, redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(isCustomSolution -> !isCustomSolution);

        when(redisClient.rxGetHashFieldValue(eq(key), eq(value)))
                .thenReturn(Single.error(new NotFoundException("")));

        WorldviewWorkflowHelper.isCustomSolution(context, redisClient)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(isCustomSolution -> !isCustomSolution);
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_create() {
        validateTransactionWorkflow(mockedTransactionWorkflow(), null, WorldviewWorkflowHelper.S3WriteOperation.CREATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_createProcessStatusSubmitted() {
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject transactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflowJson, null, WorldviewWorkflowHelper.S3WriteOperation.CREATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_createBadProcessStatus() {
        JsonObject badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        JsonObject badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, null, WorldviewWorkflowHelper.S3WriteOperation.CREATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_CREATE_FAILED));

        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, null, WorldviewWorkflowHelper.S3WriteOperation.CREATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_CREATE_FAILED));

        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, null, WorldviewWorkflowHelper.S3WriteOperation.CREATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_CREATE_FAILED));

        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.RETRYING.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, null, WorldviewWorkflowHelper.S3WriteOperation.CREATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_CREATE_FAILED));

        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, null, WorldviewWorkflowHelper.S3WriteOperation.CREATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_CREATE_FAILED));
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updatePendingStartProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updateWorkflowStates() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionWorkflow = mockedTransactionWorkflow()
                .put("currentBaseState", "newBaseState")
                .put("currentSubState", "newSubState");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updateWorkflowStatesAndProcessState() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        transactionWorkflow.put("currentBaseState", "newBaseState")
                .put("currentSubState", "newSubState");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updatePausedProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updatePausedWithErrorProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_removeBTPA() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .putNull(JsonAttributes.BASE_TRANSITION_POST_ACTION);
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL));
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_removeTransactionStartTime() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli()-1000)
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 200)
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli()-500);;
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .putNull(JsonAttributes.TRANSACTION_PROCESSING_START_TIME);
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, transactionDetailsFromStore.getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME))
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 1000000L);
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, transactionDetailsFromStore.getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME))
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, transactionDetailsFromStore.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION))
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, 0L);
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, transactionDetailsFromStore.getLong(JsonAttributes.TRANSACTION_PAUSED_START_TIME))
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, transactionDetailsFromStore.getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME))
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, transactionDetailsFromStore.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION))
                .put(JsonAttributes.TRANSACTION_PAUSED_DURATION, 1234L);
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL));
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_removeCTPA() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .putNull(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION);
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL));
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updateSubmitted_ProcessStatus_To_PENDING_START() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updateSubmitted_ProcessStatus_To_PENDING_START() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());

        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails)
                .put(JsonAttributes.WORKFLOW_BASE_STATE, "newBaseState");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails)
                .put(JsonAttributes.WORKFLOW_SUB_STATE, "newSubState");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value())
                .put(JsonAttributes.BASE_TRANSITION_POST_ACTION, "newBaseTransitionPostAction");
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value())
                .put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION, "newCustomTransitionPostAction");
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value())
                .put(JsonAttributes.MESSAGE_SERVICE, "newMessageService");
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value())
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "newPausedMessageProcessingId");
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updateSubmittedProcessStatus_ProcessStatus_To_ERROR() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updateSubmittedProcessStatus_ProcessStatus_To_ERROR() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());

        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails)
                .put(JsonAttributes.WORKFLOW_BASE_STATE, "newBaseState");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails)
                .put(JsonAttributes.WORKFLOW_SUB_STATE, "newSubState");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value())
                .put(JsonAttributes.BASE_TRANSITION_POST_ACTION, "newBaseTransitionPostAction");
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value())
                .put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION, "newCustomTransitionPostAction");
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value())
                .put(JsonAttributes.MESSAGE_SERVICE, "newMessageService");
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value())
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "newPausedMessageProcessingId");
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertFailure(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updateActiveProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_ACTIVE_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_ACTIVE_FAIL));

    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updateSubmittedProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updateErrorRetryableProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.RETRYING.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_ERROR_RETRYABLE_FAIL));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.RETRYING.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_ERROR_RETRYABLE_FAIL));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updateErrorFatalProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails)
                .put(JsonAttributes.CREATION_DATE, 1711042187312L);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test();

        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_ERROR_FATAL_FAIL));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updatePausedFatalProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails)
                .put(JsonAttributes.CREATION_DATE, 1711042187312L)
                .put(JsonAttributes.SCHEMA_VERSION, 2);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test();

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "pausedgh-ijkl-mnop-qrst-uvwxyz1234566");
        transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL));
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updateDataErrorFatalProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails);
        transactionWorkflow.getJsonObject(JsonAttributes.DATA).put("new field", "new value");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updateDataPausedProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails);
        transactionWorkflow.getJsonObject(JsonAttributes.DATA).put("new field", "new value");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updateDataPausedWithErrorProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails);
        transactionWorkflow.getJsonObject(JsonAttributes.DATA).put("new field", "new value");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updateDoneProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.MESSAGE_SERVICE, "newMessageService")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUCCESS_FAIL));

        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUCCESS_FAIL));
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_updateDataDoneProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails);
        transactionWorkflow.getJsonObject(JsonAttributes.DATA).put("new field", "new value");
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updatePendingStartProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PENDING_START_STATE_FAILED));

        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PENDING_START_STATE_FAILED));

        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PENDING_START_STATE_FAILED));

        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PENDING_START_STATE_FAILED));

        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.RETRYING.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails);
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PENDING_START_STATE_FAILED));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updateWorkflowStates() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        JsonObject badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails)
                .put("currentBaseState", "Qa")
                .put("currentSubState", "automationTesting");
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));

        transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails)
                .put("currentBaseState", "Qa")
                .put("currentSubState", "automationTesting");
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_ACTIVE_FAIL));

        transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails)
                .put("currentBaseState", "Qa")
                .put("currentSubState", "automationTesting");
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_WORKFLOW_STATE_FAILED));

        transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails)
                .put("currentBaseState", "Qa")
                .put("currentSubState", "automationTesting");
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_WORKFLOW_STATE_FAILED));

        transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.RETRYING.value());
        jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails)
                .put("currentBaseState", "Qa")
                .put("currentSubState", "automationTesting");
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_ERROR_RETRYABLE_FAIL));

        transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails)
                .put("currentBaseState", "Qa")
                .put("currentSubState", "automationTesting");
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_ERROR_FATAL_FAIL));

        transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);
        badTransactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        badTransactionWorkflowJson = mockedTransactionWorkflow()
                .put("transactionDetails", badTransactionDetails)
                .put("currentBaseState", "Qa")
                .put("currentSubState", "automationTesting");
        validateTransactionWorkflow(badTransactionWorkflowJson, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_SUCCESS_FAIL));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updatePausedProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.RETRYING.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_updatePausedWithErrorProcessStatus() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED));

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.RETRYING.value());
        transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_removeBTPA() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value())
                .putNull(JsonAttributes.BASE_TRANSITION_POST_ACTION);
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_BTPA_FAILED));
    }

    @Test
    public void testFailure_validateTransactionWorkflow_notTWR_removeCTPA() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PENDING_START.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value())
                .putNull(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION);
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertError(err -> err.getMessage().contains(TRANSACTION_WORKFLOW_UPDATE_CTPA_FAILED));
    }

    @Test
    public void testSuccess_validateTransactionWorkflow_notTWR_unpauseTransaction() {
        JsonObject transactionDetailsFromStore = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject jsonFromStore = mockedTransactionWorkflow().put("transactionDetails", transactionDetailsFromStore);

        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        JsonObject data = mockedTransactionWorkflow().getJsonObject("data")
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                        TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());
        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails)
                .put("data", data);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        data = mockedTransactionWorkflow().getJsonObject("data")
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                        TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT_BREAK.value());
        transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        transactionWorkflow = mockedTransactionWorkflow()
                .put("transactionDetails", transactionDetails)
                .put("data", data);
        validateTransactionWorkflow(transactionWorkflow, jsonFromStore, WorldviewWorkflowHelper.S3WriteOperation.UPDATE, "mockKeyRelative", contextLogger)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testTrue_IsTransactionWorkflow() {
        assertTrue(isTransactionWorkflow(mockedTransactionWorkflow()));
    }

    @Test
    public void testFalse_IsTransactionWorkflow() {
        JsonObject notTransactionWorkflow = mockedTransactionWorkflow()
                .putNull(JsonAttributes.TRANSACTION_DETAILS);
        assertFalse(isTransactionWorkflow(notTransactionWorkflow));
    }

    @Test
    public void testSuccess_unpauseTransactionWorkflow() {
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value())
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli()-1000L);
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);

        JsonObject oldDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        CommonConditionV1 condition = new CommonConditionV1().withAdditionalProperty(JsonAttributes.TRANSACTION_DETAILS, oldDetails)
                .withId(transactionWorkflow.getString(JsonAttributes.ID));
        when(s3Client.createWorkflowWorldviewAdapter(any())).thenCallRealMethod();
        WorkflowS3Adapter adapter = s3Client.createWorkflowWorldviewAdapter(S3TypeEnum.STATIC);
        adapter.setData(transactionWorkflow);

        WorldviewWorkflowHelper.processTransition(condition, false, context, adapter, redisClient, "",
                null, null)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        verify(((MessageClientRxImpl) messages), times(1))
                .unpauseTransactionWorkflowInternal(any(), any(), any());
    }

    @Test
    public void testSuccess_unpauseTransactionWorkflowFromCtpa() {
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli()-1000L);
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);

        JsonObject oldDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        CommonConditionV1 condition = new CommonConditionV1().withAdditionalProperty(JsonAttributes.TRANSACTION_DETAILS, oldDetails)
                .withId(transactionWorkflow.getString(JsonAttributes.ID)).withData(new com.tracelink.dnp.pojos.common.conditionv1.Data()
                        .withFromState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                                .withSubState("imma test")
                                .withBaseState("whatever"))
                        .withToState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                                .withSubState("beyond")
                                .withBaseState("whatever")));
        when(s3Client.createWorkflowWorldviewAdapter(any())).thenCallRealMethod();
        WorkflowS3Adapter adapter = s3Client.createWorkflowWorldviewAdapter(S3TypeEnum.STATIC);
        adapter.setData(transactionWorkflow);

        JsonObject ctpaResult = transactionWorkflow.copy();
        ctpaResult.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(Single.just(ctpaResult.toString()));

        WorldviewWorkflowHelper.processTransition(condition, false, context, adapter, redisClient, "",
                getSomeWorkflowDataSubStateTransition(), null)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        verify(((MessageClientRxImpl) messages), times(1))
                .unpauseTransactionWorkflowInternal(any(), any(), any());
    }

    @Test
    public void testSuccess_unpauseTransactionWorkflowFromCtpaCalculatePauseTime() {
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli()-1000L)
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli()-1004L);
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);

        JsonObject oldDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, 2000L)
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 30000L)
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 2000L);
        CommonConditionV1 condition = new CommonConditionV1().withAdditionalProperty(JsonAttributes.TRANSACTION_DETAILS, oldDetails)
                .withId(transactionWorkflow.getString(JsonAttributes.ID)).withData(new com.tracelink.dnp.pojos.common.conditionv1.Data()
                        .withFromState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                                .withSubState("imma test")
                                .withBaseState("whatever"))
                        .withToState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                                .withSubState("beyond")
                                .withBaseState("whatever")));
        when(s3Client.createWorkflowWorldviewAdapter(any())).thenCallRealMethod();
        WorkflowS3Adapter adapter = s3Client.createWorkflowWorldviewAdapter(S3TypeEnum.STATIC);
        adapter.setData(transactionWorkflow);

        JsonObject ctpaResult = transactionWorkflow.copy();
        ctpaResult.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
        when(javascript.execute(anyString(), anyString(), any(), any())).thenReturn(Single.just(ctpaResult.toString()));

        WorldviewWorkflowHelper.processTransition(condition, false, context, adapter, redisClient, "",
                        getSomeWorkflowDataSubStateTransition(), null)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        verify(((MessageClientRxImpl) messages), times(1))
                .unpauseTransactionWorkflowInternal(any(), any(), any());
    }

    @Test
    public void testSuccess_unpauseTransactionWorkflowWithTransitionStatusPersistAndRepeat() {
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        transactionWorkflow.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());
        transactionWorkflow.put(JsonAttributes.WORKFLOW_BASE_STATE, "next");

        JsonObject oldDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());

        CommonConditionV1 condition = new CommonConditionV1().withAdditionalProperty(JsonAttributes.TRANSACTION_DETAILS, oldDetails)
                .withId(transactionWorkflow.getString(JsonAttributes.ID));
        when(s3Client.createWorkflowWorldviewAdapter(any())).thenCallRealMethod();
        WorkflowS3Adapter adapter = s3Client.createWorkflowWorldviewAdapter(S3TypeEnum.STATIC);
        adapter.setData(transactionWorkflow);

        WorldviewWorkflowHelper.processTransition(condition, false, context, adapter, redisClient, "",
                        null, null)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSuccess_MoveFromErrorTransactionWorkflowWithTransitionStatusPersistAndRepeat() {
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        transactionWorkflow.put(JsonAttributes.WORKFLOW_BASE_STATE, "next");

        transactionWorkflow.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());

        JsonObject oldDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());

        CommonConditionV1 condition = new CommonConditionV1().withAdditionalProperty(JsonAttributes.TRANSACTION_DETAILS, oldDetails)
                .withId(transactionWorkflow.getString(JsonAttributes.ID));
        when(s3Client.createWorkflowWorldviewAdapter(any())).thenCallRealMethod();
        WorkflowS3Adapter adapter = s3Client.createWorkflowWorldviewAdapter(S3TypeEnum.STATIC);
        adapter.setData(transactionWorkflow);

        WorldviewWorkflowHelper.processTransition(condition, false, context, adapter, redisClient, "",
                        null, null)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getMap().isEmpty());
    }

    @Test
    public void testSuccess_MoveFromDoneTransactionWorkflowWithTransitionStatusPersistAndRepeat() {
        JsonObject transactionDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
        JsonObject transactionWorkflow = mockedTransactionWorkflow().put("transactionDetails", transactionDetails);
        transactionWorkflow.put(JsonAttributes.WORKFLOW_BASE_STATE, "next");

        transactionWorkflow.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());

        JsonObject oldDetails = mockedTransactionWorkflow().getJsonObject("transactionDetails")
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());

        CommonConditionV1 condition = new CommonConditionV1().withAdditionalProperty(JsonAttributes.TRANSACTION_DETAILS, oldDetails)
                .withId(transactionWorkflow.getString(JsonAttributes.ID));
        when(s3Client.createWorkflowWorldviewAdapter(any())).thenCallRealMethod();
        WorkflowS3Adapter adapter = s3Client.createWorkflowWorldviewAdapter(S3TypeEnum.STATIC);
        adapter.setData(transactionWorkflow);

        WorldviewWorkflowHelper.processTransition(condition, false, context, adapter, redisClient, "",
                        null, null)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getMap().isEmpty());
    }

    @Test
    public void testSuccess_processTransitionNonWorkflow() {
        when(s3Client.createWorkflowWorldviewAdapter(any())).thenCallRealMethod();
        WorkflowS3Adapter adapter = s3Client.createWorkflowWorldviewAdapter(S3TypeEnum.STATIC);

        WorldviewWorkflowHelper.processTransition(null, true, context, adapter, redisClient, "",
                null, null)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getMap().isEmpty());

        verify(((MessageClientRxImpl) messages), never())
                .unpauseTransactionWorkflowInternal(any(), any(), any());
    }

    @Test
    public void testGenerateTransactionS3Id () {
        String id = WorldviewWorkflowHelper.generateTransactionS3Id("mockObjectType");
        assertTrue(StringUtils.contains(id, "STATIC#tracelink_twf/"));
    }

    @Test
    public void testGetKeyRelativeFromTransaction () {
        String keyRelative = WorldviewWorkflowHelper.getKeyRelativeFromTransaction("STATIC#tracelink_twf/57/objectType=mockObjectType/id=57e970a3-41d2-4d80-97d0-10b232ffa6c2");
        assertEquals(keyRelative, "tracelink_twf/57/objectType=mockObjectType/id=57e970a3-41d2-4d80-97d0-10b232ffa6c2");
    }

    @Test
    public void testSuccess_findPerformedTransition() {
        JsonObject transaction = mockedTransactionWorkflow();
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .remove(JsonAttributes.BASE_TRANSITION_POST_ACTION);
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .remove(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION);
        CommonConditionV1 condition = new CommonConditionV1().withData(new com.tracelink.dnp.pojos.common.conditionv1.Data()
                .withFromState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                        .withBaseState("whatever")
                        .withSubState("imma test"))
                .withToState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                        .withBaseState("infinity")
                        .withSubState("beyond")));
        WorkflowData workflow = getSomeWorkflowData();

        assertTrue(Objects.isNull(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)));
        assertTrue(Objects.isNull(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)));
        assertTrue(Objects.isNull(transaction.getJsonObject(JsonAttributes.DATA)
                .getString(JsonAttributes.TRANSITION_POST_ACTION_STATUS)));
        WorldviewWorkflowHelper.findPerformedTransition(context, condition, workflow, transaction)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        assertTrue(StringUtils.equals(TransactionProcessStatus.ACTIVE.value(), transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.PROCESS_STATUS)));
        assertTrue(StringUtils.equals("btpaService|btpaType", transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)));
        assertTrue(StringUtils.equals("whatever,imma test:infinity,beyond", transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)));
        assertTrue(StringUtils.equals(TransitionPostActionStatus.PENDING.value(), transaction.getJsonObject(JsonAttributes.DATA)
                .getString(JsonAttributes.TRANSITION_POST_ACTION_STATUS)));
    }

    @Test
    public void testSuccess_findPerformedTransition_autoSubmitBaseState() {
        JsonObject transaction = mockedTransactionWorkflow();
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value());
        transaction.getJsonObject(JsonAttributes.DATA).put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                TransitionPostActionStatus.BTPA_COMPLETED.value());
        assertTrue(Objects.nonNull(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)));
        assertTrue(Objects.nonNull(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)));
        CommonConditionV1 condition = new CommonConditionV1().withData(new com.tracelink.dnp.pojos.common.conditionv1.Data()
                .withFromState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                        .withBaseState("whatever")
                        .withSubState("imma test"))
                .withToState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                        .withBaseState("infinity")
                        .withSubState("beyond")));
        WorkflowData workflow = getSomeWorkflowData();


        WorldviewWorkflowHelper.findPerformedTransition(context, condition, workflow, transaction)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();
        assertTrue(StringUtils.equals(TransactionProcessStatus.SUBMITTED.value(), transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.PROCESS_STATUS)));
        assertTrue(StringUtils.equals("btpaService|btpaType", transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)));
        assertTrue(StringUtils.equals("whatever,imma test:infinity,beyond", transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)));
        assertTrue(StringUtils.equals(TransitionPostActionStatus.PENDING.value(), transaction.getJsonObject(JsonAttributes.DATA)
                .getString(JsonAttributes.TRANSITION_POST_ACTION_STATUS)));
    }

    @Test
    public void testSuccess_findPerformedTransition_noSubmitSubStateOnly() {
        JsonObject transaction = mockedTransactionWorkflow();
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        transaction.getJsonObject(JsonAttributes.DATA).put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                TransitionPostActionStatus.BTPA_COMPLETED.value());
        CommonConditionV1 condition = new CommonConditionV1().withData(new com.tracelink.dnp.pojos.common.conditionv1.Data()
                .withFromState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                        .withBaseState("whatever")
                        .withSubState("imma test"))
                .withToState(new com.tracelink.dnp.pojos.common.conditionv1.WorkflowState()
                        .withBaseState("whatever")
                        .withSubState("beyond")));
        WorkflowData workflow = getSomeWorkflowDataSubStateTransition();

        WorldviewWorkflowHelper.findPerformedTransition(context, condition, workflow, transaction)
                .doOnSuccess(x -> System.out.println("success: " + x))
                .doOnError(ex -> System.out.println("error: " + ex))
                .test()
                .assertNoErrors();

        assertTrue(StringUtils.equals(TransactionProcessStatus.PAUSED_WTH_ERROR.value(), transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.PROCESS_STATUS)));
        assertTrue(StringUtils.equals("someMockedBTPA", transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)));
        assertTrue(StringUtils.equals("whatever,imma test:whatever,beyond", transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)));
        assertTrue(StringUtils.equals(TransitionPostActionStatus.BTPA_COMPLETED.value(), transaction.getJsonObject(JsonAttributes.DATA)
                .getString(JsonAttributes.TRANSITION_POST_ACTION_STATUS)));
    }

    private void setMocksForDefaultManifestRoutingWithNotFoundError(String currentManifestId) {
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(currentManifestId, CONTEXTUAL_OWNER)));
        when(entryManager.getRouteFQNForAppManifest(anyString(), anyString(), anyString()))
                .thenReturn(Single.just(EMPTY));
    }

    private void setMocksForCurrentManifestRoutingReturnWorkflowVersion(String currentManifestId, String workflowVersionId) {
        when(entryManager.getCurrentRoutedManifest(anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.just(Pair.of(currentManifestId, CONTEXTUAL_OWNER)));
        when(entryManager.getRouteFQNForAppManifest(anyString(), anyString(), anyString()))
                .thenReturn(Single.just(workflowVersionId));
    }

    private void setMocksForDefaultManifestRoutingReturnWorkflowVersion(String defaultManifestId, String workflowVersionId) {
        when(entryManager.getDefaultManifestForApp(anyString()))
                .thenReturn(Single.just(defaultManifestId));
        when(entryManager.getRouteFQNForAppManifest(anyString(), anyString(), anyString()))
                .thenReturn(Single.just(workflowVersionId));
    }

    private static void mockRedisWithWorkflowAndSubworkflowData(String workflowVersion, String subWorkflowId,
                                                         String baseWorkflowBlob, String subWorkflowBlob) {
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of(workflowVersion, baseWorkflowBlob,
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of(subWorkflowId, subWorkflowBlob,
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
    }

    @Test
    public void test_calculateTransactionPauseTime() {
        JsonObject expectedDetails = new TLJsonObject()
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value())
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli()-500);
        JsonObject response = WorldviewWorkflowHelper.calculateTransactionPauseTime(
                expectedDetails, Instant.now().toEpochMilli()-5000);
        assertTrue("Paused duration should be greater than expected",
                response.getLong(JsonAttributes.TRANSACTION_PAUSED_DURATION) > 200L);

    }

    @Test
    public void test_calculateTransactionProcessingTime() {
        JsonObject expectedDetails = new TLJsonObject()
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value())
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli()-2000)
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L);
        JsonObject response = WorldviewWorkflowHelper.calculateTransactionProcessingTime(expectedDetails, Instant.now().toEpochMilli()-5000);
        System.out.println("processingTime " + response.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION));
        assertTrue("transaction duration should be greater than expected",
                response.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION) > 100L);

    }

    @Test
    public void test_removeTransactionFieldsAndUpdateS3ForNewTransaction() {
        JsonObject transactionJson = mockedTransactionWorkflow();
        TLJsonObject transaction = TLJsonObject.of(transactionJson.getMap());
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value())
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 1234L)
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L)
                .put(JsonAttributes.IS_RESPONSE_SENT, false);
        transaction.getJsonObject(JsonAttributes.DATA).put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                TransitionPostActionStatus.BTPA_COMPLETED.value());
        removeTransactionProcessingFieldsUpdateIntoS3(context, transaction, "transactionId",
                "$.transactionDetails.transactionProcessingStartTime: $.transactionDetails.isResponseSent:", true)
                .test()
                .assertNoErrors();

        assertTrue(!transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME));
        assertTrue(!transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).containsKey(JsonAttributes.TRANSACTION_PROCESSING_DURATION));
        assertTrue(!transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).containsKey(JsonAttributes.IS_RESPONSE_SENT));

        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());

    }

    @Test
    public void test_removeTransactionFieldsAndUpdateS3ForExistingTransaction() {
        JsonObject transactionJson = mockedTransactionWorkflow();
        TLJsonObject transaction = TLJsonObject.of(transactionJson.getMap());
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value())
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 1234L)
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L)
                .put(JsonAttributes.IS_RESPONSE_SENT, Boolean.TRUE);
        transaction.getJsonObject(JsonAttributes.DATA).put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                TransitionPostActionStatus.BTPA_COMPLETED.value());
        removeTransactionProcessingFieldsUpdateIntoS3(context, transaction, "transactionId",
                "$.transactionDetails.transactionProcessingStartTime:", false)
                .test()
                .assertNoErrors();

        assertTrue(!transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME));
        assertTrue(!transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).containsKey(JsonAttributes.TRANSACTION_PROCESSING_DURATION));
        assertTrue(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).containsKey(JsonAttributes.IS_RESPONSE_SENT));

        removeTransactionProcessingFieldsUpdateIntoS3(context, transaction, "transactionId",
                "$.transactionDetails.isResponseSent:", false)
                .test()
                .assertNoErrors();
        assertTrue(!transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).containsKey(JsonAttributes.IS_RESPONSE_SENT));

        verify(context.worldview().tls3(), times(2))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());

    }

    private PutObjectResponse createPutObjectResponse() {
        return PutObjectResponse.builder()
                .eTag("my-tag")
                .expiration(Instant.now().toString())
                .requestCharged(RequestCharged.REQUESTER)
                .versionId(uuid())
                .build();
    }

    private WorkflowData getSomeWorkflowData() {
        WorkflowData workflow = new WorkflowData();
        workflow.setBaseStates(List.of(new WorkflowData.BaseState("whatever", ""),
                new WorkflowData.BaseState("infinity", "")));
        workflow.setTransitions(List.of(
                new WorkflowData.Transition("whatever", "infinity",
                        "", "", "only", false,
                        "btpaService", "btpaType")));
        SubWorkflowData subWorkflow = new SubWorkflowData();
        subWorkflow.setSubStates(List.of(new SubWorkflowData.SubState("whatever", "imma test", ""),
                new SubWorkflowData.SubState("infinity", "beyond", "")));
        subWorkflow.setCustomTransitions(List.of(new SubWorkflowData.CustomTransition(
                "imma test", "beyond", "", "describ", "only1",
                "whatever", "infinity", List.of(new SubWorkflowData.CodeSnippit()),
                List.of(new SubWorkflowData.CodeSnippit()), "owner")));
        workflow.setSubWorkflow(subWorkflow);

        return workflow;
    }

    private WorkflowData getSomeWorkflowDataSubStateTransition() {
        WorkflowData workflow = new WorkflowData();
        workflow.setBaseWorkflowId("anIdForTheBaseWorkflowWhatDoYouWantFromMeGoAway");
        workflow.setBaseStates(List.of(new WorkflowData.BaseState("whatever", ""),
                new WorkflowData.BaseState("infinity", "")));
        workflow.setTransitions(List.of(
                new WorkflowData.Transition("whatever", "infinity",
                        "", "", "only", false,
                        "btpaService", "btpaType")));
        SubWorkflowData subWorkflow = new SubWorkflowData();
        subWorkflow.setBaseWorkflowId("anIdForTheBaseWorkflowWhatDoYouWantFromMeGoAway");
        subWorkflow.setSubStates(List.of(new SubWorkflowData.SubState("whatever", "imma test", ""),
                new SubWorkflowData.SubState("whatever", "beyond", "")));
        subWorkflow.setCustomTransitions(List.of(new SubWorkflowData.CustomTransition(
                "imma test", "beyond", "", "describ", "only1",
                "whatever", "whatever", List.of(new SubWorkflowData.CodeSnippit()),
                List.of(new SubWorkflowData.CodeSnippit("code", null)), "owner")));
        workflow.setSubWorkflow(subWorkflow);

        return workflow;
    }

    private JsonObject mockedTransactionWorkflow() {
        return new JsonObject()
                .put("id", "11111111-1111-1111-1111-111111111111")
                .put("subType", "ext_transaction")
                .put("objectType", "workflow-manager:transaction")
                .put("schemaId", "workflow-manager:transaction")
                .put("ownerId", "00000000-0000-0000-0000-000000000000")
                .put("contextualOwnerId", "00000000-0000-0000-0000-000000000000")
                .put("schemaVersion", 1)
                .put("creationDateTime", 1711042187311L)
                .put("lastUpdatedByUserId", "someUser")
                .put("lastUpdatedDateTime", 1718888887311L)
                .put("createdByUserId", "someUser")
                .put("currentBaseState", "IN_PROCESS")
                .put("currentSubState", "Dev")
                .put("transactionDetails", new JsonObject()
                        .put(JsonAttributes.PROCESS_STATUS, "PENDING_START")
                        .put("pausedMessageProcessingId", "pausedgh-ijkl-mnop-qrst-uvwxyz123456")
                        .put("messageService", "transactionMessageServiceName")
                        .put("baseTransitionPostAction", "someMockedBTPA")
                        .put("customTransitionPostAction", "someMockedCTPA"))
                .put("data", new JsonObject()
                        .put("testDocumentFields", new JsonArray()
                                .add(new JsonObject()
                                        .put("testFieldTitle", "fieldTitleOne")
                                        .put("testFieldImageUrl", "fieldOne")
                                        .put("testFieldDescription", "fieldOneDesc"))
                                .add(new JsonObject()
                                        .put("testFieldTitle", "fieldTitleTwo")
                                        .put("testFieldImageUrl", "fieldTwo")
                                        .put("testFieldDescription", "fieldTwoDesc")))
                        .put("testDocumentType", "someType")
                        .put("testDocumentName", "someName")
                        .put("testDocumentTitle", "someTitle"));
    }

    private JsonObject mockJsonObject() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        return jsonObject;
    }

    private JsonObject mockSameJsonObject() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        jsonObject.put(JsonAttributes.WORKFLOW_BASE_STATE, "mockExistingBaseState1");
        return jsonObject;
    }

    private JsonObject mockNewJsonObject1() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        jsonObject.put(JsonAttributes.WORKFLOW_BASE_STATE, "mockNewBaseState1");
        return jsonObject;
    }

    private JsonObject mockNewJsonObject2() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        jsonObject.put(JsonAttributes.WORKFLOW_BASE_STATE, "mockNewBaseState1");
        jsonObject.put(JsonAttributes.WORKFLOW_SUB_STATE, "mockNewSubState1");
        return jsonObject;
    }

    private JsonObject mockNewJsonObject3() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        jsonObject.put(JsonAttributes.WORKFLOW_BASE_STATE, "startingBase1");
        return jsonObject;
    }

    private JsonObject mockNewJsonObject4() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        jsonObject.put(JsonAttributes.WORKFLOW_BASE_STATE, "startingBase3");
        jsonObject.put(JsonAttributes.WORKFLOW_SUB_STATE, "startingSub1");
        return jsonObject;
    }

    private JsonObject mockNewJsonObject5() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        jsonObject.put(JsonAttributes.WORKFLOW_BASE_STATE, "startingBase3");
        return jsonObject;
    }

    private JsonObject mockNewJsonObject6() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        jsonObject.put(JsonAttributes.WORKFLOW_BASE_STATE, "mockNewBaseState1");
        jsonObject.put(JsonAttributes.WORKFLOW_SUB_STATE, "mockNewSubState1");
        jsonObject.put(JsonAttributes.OBJECT_TYPE, APP_NAME + ":mockObjectType");
        return jsonObject;
    }


    private JsonObject mockNewJsonObjectEmptySubState() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put(JsonAttributes.ID, "mockId");
        jsonObject.put(JsonAttributes.SCHEMA_ID, "mockSchemaId123");
        jsonObject.put(JsonAttributes.WORKFLOW_BASE_STATE, "mockNewBaseState1");
        jsonObject.put(JsonAttributes.WORKFLOW_SUB_STATE, "");
        return jsonObject;
    }

    private static Single<ReadResult> getMockedReadResultBaseState() {

        MetadataImpl metadataBuilder = new MetadataImpl("schema1", 1, "pk1", 1, "", 0);
        ReadResultEntryImpl entry = new ReadResultEntryImpl(metadataBuilder, "schema1#pk1",
            "{\n"
                + "  \"id\" : \"mockId\",\n"
                + "  \"schemaId\" : \"mockSchemaId\",\n"
                + "  \"objectType\" : \"module:mockObjectType:v1\",\n"
                + "  \"currentBaseState\" : \"mockExistingBaseState1\"\n"
                + "}");
        List<ReadResultEntryImpl> entries = new ArrayList<>();
        entries.add(entry);
        return Single.just(new ReadResultImpl(entries));
    }

    private static Single<ReadResult> getMockedReadResultSubState() {

        MetadataImpl metadataBuilder = new MetadataImpl("schema1", 1, "pk1", 1, "", 0);
        ReadResultEntryImpl entry = new ReadResultEntryImpl(metadataBuilder, "schema1#pk1",
            "{\n"
                + "  \"id\" : \"mockId\",\n"
                + "  \"schemaId\" : \"mockSchemaId\",\n"
                + "  \"objectType\" : \"module:mockObjectType:v1\",\n"
                + "  \"currentBaseState\" : \"mockExistingBaseState1\",\n"
                + "  \"currentSubState\" : \"mockExistingSubState1\"\n"
                + "}");
        List<ReadResultEntryImpl> entries = new ArrayList<>();
        entries.add(entry);
        return Single.just(new ReadResultImpl(entries));
    }

    public WorkflowManagerActionRetrieveWorkflowResponseV5 mockResponseSendEvent(String baseOrSub) {
        WorkflowManagerActionRetrieveWorkflowResponseV5 response = new WorkflowManagerActionRetrieveWorkflowResponseV5();

        JsonObject jsonSubData = new JsonObject()
                .put("baseStates", new JsonArray()) // Empty array
                .put("subWorkflow", new JsonObject()
                        .put("customTransitions", new JsonArray()
                                .add(new JsonObject()
                                        .put("customTransitionName", "Approve")
                                        .put("customTransitionDescription", "Approval")
                                        .put("fromSubStateName", "qacsub1")
                                        .put("postCustomTransitionActionSnippet", new JsonArray())
                                        .put("customTransitionConditionSnippet", new JsonArray())
                                        .put("fromBaseStateName", "Qa")
                                        .put("toBaseStateName", "Approval"))
                                .add(new JsonObject()
                                        .put("toSubStateName", "qacsub1")
                                        .put("customTransitionName", "StartQa")
                                        .put("customTransitionDescription", "StartQa")
                                        .put("fromSubStateName", "devcsub2")
                                        .put("postCustomTransitionActionSnippet", new JsonArray())
                                        .put("customTransitionConditionSnippet", new JsonArray())
                                        .put("fromBaseStateName", "Dev")
                                        .put("toBaseStateName", "Qa"))
                                .add(new JsonObject()
                                        .put("customTransitionName", "SoftSkip")
                                        .put("customTransitionDescription", "toapproval")
                                        .put("fromSubStateName", "devcsub2")
                                        .put("postCustomTransitionActionSnippet", new JsonArray())
                                        .put("customTransitionConditionSnippet", new JsonArray())
                                        .put("fromBaseStateName", "Dev")
                                        .put("toBaseStateName", "Approval")))
                        .put("subStates", new JsonArray()
                                .add(new JsonObject()
                                        .put("baseStateName", "Dev")
                                        .put("subStateName", "devcsub2"))
                                .add(new JsonObject()
                                        .put("baseStateName", "Dev")
                                        .put("subStateName", "devcsub1"))
                                .add(new JsonObject()
                                        .put("baseStateName", "Qa")
                                        .put("subStateName", "qacsub1"))))
                .put("transitions", new JsonArray());

        JsonObject jsonBaseData = new JsonObject()
                .put("objectTypeId", "6675fef3-d3c1-4995-bbf9-b380d13b93e3")
                .put("baseStates", new JsonArray()
                        .add(new JsonObject().put("baseStateName", "draft"))
                        .add(new JsonObject().put("baseStateName", "new"))
                        .add(new JsonObject().put("baseStateName", "Begin"))
                        .add(new JsonObject().put("baseStateName", "pendingApproval"))
                        .add(new JsonObject().put("baseStateName", "approved"))
                        .add(new JsonObject().put("baseStateName", "original")))
                .put("workflowVersion", "88bd9c2d-b953-43b7-91c3-3e2e043a5376")
                .put("transitions", new JsonArray()
                        .add(new JsonObject()
                                .put("fromState", "new")
                                .put("toState", "draft")
                                .put("isDefault", false)
                                .put("transitionDescription", "descriptions")
                                .put("transitionName", "SameNameForTesting"))
                        .add(new JsonObject()
                                .put("fromState", "new")
                                .put("toState", "original")
                                .put("isDefault", false)
                                .put("transitionDescription", "descriptions")
                                .put("transitionName", "SameNameForTesting"))
                        .add(new JsonObject()
                                .put("fromState", "original")
                                .put("toState", "new")
                                .put("isDefault", false)
                                .put("transitionDescription", "descriptions")
                                .put("transitionName", "SameNameForTesting"))
                        .add(new JsonObject()
                                .put("fromState", "pendingApproval")
                                .put("toState", "approved")
                                .put("isDefault", false)
                                .put("transitionDescription", "description2")
                                .put("transitionName", "SameNameForTesting"))
                        .add(new JsonObject()
                                .put("fromState", "Begin")
                                .put("toState", "original")
                                .put("isDefault", false)
                                .put("transitionDescription", "descriptions")
                                .put("transitionName", "begin"))
                        .add(new JsonObject()
                                .put("fromState", "draft")
                                .put("toState", "pendingApproval")
                                .put("isDefault", false)
                                .put("transitionDescription", "descriptions")
                                .put("transitionName", "SameNameForTesting")))
                .put("workflowId", "2a151f9a-af6c-4db1-9802-b1cba89a6b45");

        try {
            // Select the correct JSON data
            Map<String, Object> jsonMap = baseOrSub.equals("subWorkflow") ? jsonSubData.getMap() : jsonBaseData.getMap();

            com.tracelink.dnp.pojos.workflowmanager.actionretrieveworkflowresponsev5.Data dataObject =
                    new com.tracelink.dnp.pojos.workflowmanager.actionretrieveworkflowresponsev5.Data();

            // Convert JsonArray to List before adding it to additional properties
            jsonMap.forEach((key, value) -> {
                if (value instanceof JsonArray) {
                    List<Object> convertedList = ((JsonArray) value).stream()
                            .map(obj -> obj instanceof JsonObject ? ((JsonObject) obj).getMap() : obj)
                            .collect(Collectors.toList());
                    dataObject.withAdditionalProperty(key, convertedList);
                } else {
                    dataObject.withAdditionalProperty(key, value);
                }
            });

            response.withData(dataObject);
        } catch (Exception e) {
            e.printStackTrace();
        }
        return response;
    }



    private Single<TLObject> mockConditionResponse() {
        return Single.just(new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(true)));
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

    private CommonConditionV1 mockBlankCondition() {
        return new CommonConditionV1().withData(new com.tracelink.dnp.pojos.common.conditionv1.Data());
    }

    private List<WorkflowState> mockStartingStates() {
        List<WorkflowState> startingStates = new ArrayList<>();
        WorkflowState state1 = new WorkflowState("startingBase1", "startingBase1");
        WorkflowState state2 = new WorkflowState("startingBase2", "startingBase2");
        WorkflowState state3 = new WorkflowState("startingBase3", "startingSub1", "startingBase3", "startingSub1");
        WorkflowState state4 = new WorkflowState("startingBase4", "startingSub2", "startingBase4", "startingSub2");
        startingStates.add(state1);
        startingStates.add(state2);
        startingStates.add(state3);
        startingStates.add(state4);
        return startingStates;
    }

    private List<WorkflowState> mockStartingStatesSingleBaseMultipleSubStates() {
        List<WorkflowState> startingStates = new ArrayList<>();
        WorkflowState state1 = new WorkflowState("firstState", "startingBase1");
        WorkflowState state3 = new WorkflowState("firstState", "1", "startingBase1", "startingSub1");
        WorkflowState state4 = new WorkflowState("firstState", "2", "startingBase1", "startingSub2");
        startingStates.add(state1);
        startingStates.add(state3);
        startingStates.add(state4);
        return startingStates;
    }

    public TLS3WriteResultImp mockWriteResult() {
        List<WriteResultEntry> mockEntries = new ArrayList<>();
        mockEntries.add(new TLS3WriteResultEntryImpl("some-id", "success", "1"));
        return new TLS3WriteResultImp(mockEntries);
    }

    private Single<String> mockJavascriptResponse(boolean success) {
        return Single.just(Boolean.toString(success));
    }

    private static class ReadResultImpl implements ReadResult {

        List<ReadResultEntry> documents = new ArrayList<>();

        public ReadResultImpl(List<ReadResultEntryImpl> document) {
            documents.addAll(document);
        }

        @Override
        public List<ReadResultEntry> documents() {
            return documents;
        }

        @Override
        public List<Facet> facets() {
            return null;
        }

        @Override
        public String pagingInfo() {
            return null;
        }

        @Override
        public long getDbTxId() {
            return 0;
        }

        public void setDocuments(List<ReadResultEntry> documents) {
            this.documents = documents;
        }
    }

    private static class ReadResultEntryImpl implements ReadResultEntry {
        Metadata metadata;
        String primaryKey;
        String payload;

        public ReadResultEntryImpl(MetadataImpl metadata, String primaryKey, String payload) {
            this.metadata = metadata;
            this.primaryKey = primaryKey;
            this.payload = payload;
        }

        @Override
        public Optional<String> primaryKey() {
            return Optional.of(primaryKey);
        }

        @Override
        public Optional<String> payload() {
            return Optional.of(payload);
        }

        @Override
        public Optional<Metadata> metadata() {
            return Optional.of(metadata);
        }

        public void setPayload(String payload) {
            this.payload = payload;
        }
    }

    private static class MetadataImpl implements Metadata {
        String schemaId;
        int schemaVersion;
        String primaryKey;
        int dataVersion;
        String indexTarget;
        long dbTxId;

        public MetadataImpl(String schemaId, int schemaVersion, String primaryKey,
                            int dataVersion, String indexTarget, long dbTxId) {
            this.schemaId = schemaId;
            this.schemaVersion = schemaVersion;
            this.primaryKey = primaryKey;
            this.dataVersion = dataVersion;
            this.indexTarget = indexTarget;
            this.dbTxId = dbTxId;

        }

        @Override
        public String getSchemaId() {
            return schemaId;
        }

        public void setSchemaId(String schemaId) {
            this.schemaId = schemaId;
        }

        @Override
        public int getSchemaVersion() {
            return schemaVersion;
        }

        public void setSchemaVersion(int schemaVersion) {
            this.schemaVersion = schemaVersion;
        }

        @Override
        public String getPrimaryKey() {
            return primaryKey;
        }

        public void setPrimaryKey(String primaryKey) {
            this.primaryKey = primaryKey;
        }

        @Override
        public int getDataVersion() {
            return dataVersion;
        }

        public void setDataVersion(int dataVersion) {
            this.dataVersion = dataVersion;
        }

        @Override
        public String getIndexTarget() {
            return indexTarget;
        }

        public void setIndexTarget(String indexTarget) {
            this.indexTarget = indexTarget;
        }

        @Override
        public long getDbTxId() {
            return dbTxId;
        }

        public void setDbTxId(long dbTxId) {
            this.dbTxId = dbTxId;
        }
    }
}
