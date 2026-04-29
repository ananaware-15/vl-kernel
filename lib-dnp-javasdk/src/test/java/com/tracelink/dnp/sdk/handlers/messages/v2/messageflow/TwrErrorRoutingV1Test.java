/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.models.TLJsonObject;

import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultImp;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;

import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeTransitionHandlerV1Test.TRANSACTION_ID;

import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.ERROR_MESSAGE;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.WAS_TRANSACTION_IN_ERROR_STATE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Test class for message error handling utils.
 * Created on 31MAR2022
 *
 * @author Alex Stucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class, MPFPayloadScanner.class, SchemasRepo.class, WorldviewWorkflowHelper.class,})
public class TwrErrorRoutingV1Test extends MPFTestBaseHelper {
    private TWRErrorRoutingHandler handler;
    private TWRErrorRoutingHandler spyHandler;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private TLJsonObject transformablePayload;
    private DnpContextRx context = mock(DnpContextRx.class);
    private final DnpContextRxImpl contextImp = mock(DnpContextRxImpl.class);
    private final Headers headers = mock(Headers.class);
    private final EventHeaders eventHeaders = mock(EventHeaders.class);
    private static S3ClientRxImpl s3ClientRx;
    private static TLS3ClientRxImpl tls3ClientRx;
    private static WorldviewClientRxImpl worldviewRx;
    private final SolutionClient solution = mock(SolutionClient.class);
    private final ElasticsearchClientRx elasticSearchClientRx = mock(ElasticsearchClientRx.class);
    private final String DEFAULT_OBJECT_TYPE = "appname:objectType";
    private static MessageHeaders messageHeaders;
    private static TransportClientRx transportClient;
    private static MessageClientRx messageClient;
    private static MetricClient metrics;
    private static Timer timer = mock(Timer.class);
    private static Counter counter = mock(Counter.class);
    //private static SolutionClient solution;
    private static InOrder inOrder;
    private ArgumentCaptor<JsonObject> jsonObjectCaptor;

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", TwrErrorRoutingV1Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        VertxHelper.close();
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", TwrErrorRoutingV1Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        super.init();
        context = mock(DnpContextRx.class);
        redisClient = mock(RedisClient.class);
        handler = new TWRErrorRoutingHandler();
        ContextLogger logger = mock(ContextLogger.class);
        jsonObjectCaptor = ArgumentCaptor.forClass(JsonObject.class);
        when(context.log()).thenReturn(logger);
        when(context.headers()).thenReturn(headers);
        when(context.headers().event()).thenReturn(eventHeaders);
        when(eventHeaders.contextualOwner()).thenReturn("mockContextualOwnerId");
        worldviewRx = mock(WorldviewClientRxImpl.class);
        when(context.worldview()).thenReturn(worldviewRx);
        s3ClientRx = mock(S3ClientRxImpl.class);
        when(context.worldview().s3()).thenReturn(s3ClientRx);
        tls3ClientRx = mock(TLS3ClientRxImpl.class);
        when(context.worldview().tls3()).thenReturn(tls3ClientRx);
        when(contextImp.log()).thenReturn(logger);
        when(contextImp.headers()).thenReturn(headers);
        when(contextImp.headers().event()).thenReturn(eventHeaders);
        when(contextImp.getRedisClient()).thenReturn(redisClient);
        when(contextImp.worldview()).thenReturn(mock(WorldviewClientRx.class));
        when(contextImp.worldview().s3()).thenReturn(s3ClientRx);
        when(contextImp.getRedisClient()).thenReturn(redisClient);
        when(worldviewRx.getRawS3Client()).thenReturn(s3ClientRx);

        PowerMockito.mockStatic(WorldviewWorkflowHelper.class);
        when(WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(any(), any(), any(), anyBoolean()))
                .thenReturn(Single.just(Triple.of("", "wfVersion", "ownerId")));

        Message message = new Message()
                .withMessageProcessingId("mockedMessageProcessingId")
                .withPayloadSchemaName(DEFAULT_OBJECT_TYPE + ":v1.json")
                .withMessageType(MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE)
                .withMessageService("TransactionProcessingMessageService")
                .withMessageClass(MPFMessageClass.TRANSACTION_REQUEST)
                .withTransactionObjectId(TRANSACTION_ID);
        message.setContextVariables(new HashMap<>());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, true));
        when(WorldviewWorkflowHelper.invokePauseMessageHandler(any(),any(), any())).thenReturn(Completable.complete());
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(
                existingData(false, "false")));

    }


    @Test
    public void testCallErrorBtpaIfPresent() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId("transactionObject");

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(contextImp, payload)
                .test()
                .assertNoErrors()
                .assertValue(val -> val.getRequestList().get(0).getMessageService().equals("mockErrorMessageService"))
                .assertValue(val -> val.getRequestList().get(0).getMessageType().equals("mockErrorMessageType"));
    }

    @Test
    public void testThrowErrorIfErrorBtpaIfNotPresent() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false));

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(contextImp, payload)
                .test()
                .assertError(InternalServerErrorException.class);
    }

    @Test
    public void testThrowErrorIfWasTransactionInErrorStateTrue() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(
                existingData(false, "true")));

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(contextImp, payload)
                .test()
                .assertError(NonRetryableException.class);
    }

    private JsonObject existingData(boolean transactionProcessing, String wasTransactionInError) {
        JsonObject data = new JsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        JsonObject existing = new JsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "appname:objectType");
        existing.put(JsonAttributes.SCHEMA_VERSION, 1);
        existing.put(JsonAttributes.DATA_VERSION, 5);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ERROR.value());
        existing.put(WAS_TRANSACTION_IN_ERROR_STATE, wasTransactionInError);
        if (transactionProcessing) {
            existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli()-200)
                    .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli())
                    .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L);;
        }
        return existing;
    }

    private Single<WorkflowData> mockWorkflowBlob(
            boolean addMpfToTransition, boolean addCtpa, boolean errorBtpa) {
        WorkflowData workflowData = new WorkflowData();
        workflowData.setBaseStates(new ArrayList<>());
        workflowData.setObjectTypeId("mockObjectTypeId");
        workflowData.setApplicationId("mockApplicationId");
        workflowData.withPauseMessageFlowTypeFqn("PauseMessageFlowType");
        if (errorBtpa) {
            workflowData.withErrorMessageFlowTypeFqn("mockErrorMessageType");
            workflowData.withErrorMessageFlowService("mockErrorMessageService");
        }
        ArrayList<WorkflowData.Transition> transitionList = new ArrayList<>();
        transitionList.add(new WorkflowData.Transition("whatever", "next", "lol", "PreciousBooty", "Unworthy", false));
        transitionList.add(new WorkflowData.Transition("Begin", "next", "eargddf", "why", "help", false));
        transitionList.add(new WorkflowData.Transition("Begin", "otherNext", "nosegddf", "what", "ayuda", true));
        if (addMpfToTransition) {
            transitionList.get(0).messageService = "IBetThisServiceDoesn'tEvenWork";
            transitionList.get(0).messageTypeFqn = "NotMYType";
        }
        workflowData.setTransitions(transitionList);
        workflowData.setDescription("mockTransition");
        return Single.just(workflowData);
    }

    public TLS3WriteResultImp mockWriteResult() {
        List<WriteResultEntry> mockEntries = new ArrayList<>();
        mockEntries.add(new TLS3WriteResultEntryImpl("some-id", "success", "1"));
        return new TLS3WriteResultImp(mockEntries);
    }
}
