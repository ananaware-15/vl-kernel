package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.workflow.SubWorkflowData;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.TransitionPostActionStatus;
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
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ConflictException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultImp;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.runner.RunWith;

import org.mockito.InOrder;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import io.reactivex.Maybe;
import io.reactivex.Single;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.*;
import static com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeMainHandlerV1.BTPA_REPEAT_COUNT;
import static com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeMainHandlerV1.ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeTransitionHandlerV1Test.TRANSACTION_ID;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;

/**
 * Created by jlamendola on 08Feb2023
 */
@PrepareForTest({JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MessageUtils.class, WorldviewWorkflowHelper.class, Utils.class})
@RunWith(PowerMockRunner.class)
public class TransactionWorkflowRuntimeMainHandlerV1Test extends MPFTestBaseHelper {
    private TransactionWorkflowRuntimeMainHandlerV1 handler;
    private TransactionWorkflowRuntimeMainHandlerV1 spyHandler;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private TLJsonObject transformablePayload;
    private DnpContextRx context = mock(DnpContextRx.class);
    private final Headers headers = mock(Headers.class);
    private final EventHeaders eventHeaders = mock(EventHeaders.class);
    private static S3ClientRxImpl s3ClientRx;
    private static TLS3ClientRxImpl tls3ClientRx;
    private static WorldviewClientRxImpl worldviewRx;
    private final SolutionClient solution = mock(SolutionClient.class);
    private final ElasticsearchClientRx elasticSearchClientRx = mock(ElasticsearchClientRx.class);
    private final String DEFAULT_OBJECT_TYPE = "appname:objectType";
    private static RedisClient redisClient;
    private static MessageHeaders messageHeaders;
    private static TransportClientRx transportClient;
    private static MessageClientRx messageClient;
    private static MetricClient metrics;
    private static Timer timer = mock(Timer.class);
    private static Counter counter = mock(Counter.class);
    //private static SolutionClient solution;
    private static InOrder inOrder;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TransactionWorkflowRuntimeMainHandlerV1Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TransactionWorkflowRuntimeMainHandlerV1Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
    }

    public void init() {
        super.init();
        context = mock(DnpContextRx.class);
        redisClient = mock(RedisClient.class);
        handler = new TransactionWorkflowRuntimeMainHandlerV1().withRedisClient(redisClient);
        ContextLogger logger = mock(ContextLogger.class);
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
        when(worldviewRx.getRawS3Client()).thenReturn(s3ClientRx);
        when(context.configuration()).thenReturn(spy(ConfigurationClient.class));
        when(context.configuration().getValue(any(), any(), eq(Integer.class))).thenReturn(100);
        //solution = mock(SolutionClient.class);
        when(context.solution()).thenReturn(solution);
        when(solution.id()).thenReturn("mockSolutionId");
        transportClient = spy(TransportClientRx.class);
        Mockito.when(context.transport()).thenReturn(transportClient);
        messageHeaders = mock(MessageHeaders.class);
        when(messageHeaders.contextualOwner()).thenReturn("mockContextualOwnerId");
        messageClient = mock(MessageClientRx.class);
        when(context.transport().messages()).thenReturn(messageClient);
        when(messageClient.getMpfVersion()).thenReturn(MPFVersion.V2);
        metrics = mock(MetricClient.class);
        when(context.metric()).thenReturn(metrics);
        when(metrics.timer(any(), anyString(), anyList(), anyBoolean())).thenReturn(timer);
        counter = mock(Counter.class);
        when(context.metric().counter(any(), any(), anyList())).thenReturn(counter);
        when(headers.message()).thenReturn(messageHeaders);
        when(context.javaScript()).thenReturn(spy(JavaScriptClientRx.class));
        spyHandler = spy(handler);
        inOrder = Mockito.inOrder(spyHandler);

        when(context.solution()).thenReturn(solution);
        when(solution.id()).thenReturn("SolveTheEquation");

        PowerMockito.mockStatic(WorldviewWorkflowHelper.class);
        when(WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(any(), any(), any(), anyBoolean()))
                .thenReturn(Single.just(Triple.of("", "wfVersion", "ownerId")));
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState)));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false, true, false, false));
        when(WorldviewWorkflowHelper.buildTransactionObjectKeyRelative(any(), any())).thenReturn(TRANSACTION_ID);
        when(WorldviewWorkflowHelper.invokeTransitionMessage(any(),any())).thenReturn(Completable.complete());
        when(WorldviewWorkflowHelper.getObjectTypeFromJson(any(), any())).thenReturn("appname:objectType");
        when(WorldviewWorkflowHelper.getKeyRelativeFromTransaction(any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.generateTransactionS3Id(any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.convertGuidToS3Identifier(any(), any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.isBtpaOperationStatus(any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(any(), any(), any()))
                .thenReturn(Single.just(mockWriteResult()));
        when(WorldviewWorkflowHelper.handleIdempotencyCheck(any(), any(), any(), any(), any())).thenReturn(Single.just(
                new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)));
        when(WorldviewWorkflowHelper.buildKeyRelativeWithUuid(any(), any(), anyBoolean()))
                .thenReturn("tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000-uuid");

        PowerMockito.mockStatic(Utils.class);
        when(Utils.hasField(any(), anyString())).thenCallRealMethod();
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existingData(false)));

        when(tls3ClientRx.upsert(any(), any(), any(), any(), any())).thenReturn(Single.just(mockWriteResult()));

        //Power mockito gets mad when you don't try or throw exception and this method is used in other mpf stuff
        // so throwing was less of an option (oh well)
        try {
            PowerMockito.when(WorldviewWorkflowHelper.class, "doAllFromToStatesMatch", any(), any(), any())
                    .thenCallRealMethod();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.just(TLJsonObject.of(existingData(false).getMap())));

        Message message = new Message()
                .withMessageProcessingId("mockedMessageProcessingId")
                .withPayloadSchemaName(DEFAULT_OBJECT_TYPE + ":v1.json")
                .withMessageType(MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE)
                .withMessageService("TransactionProcessingMessageService")
                .withMessageClass(MPFMessageClass.TRANSACTION_REQUEST)
                .withTransactionObjectId(TRANSACTION_ID);
        message.setContextVariables(new HashMap<>());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        transformablePayload = new TLJsonObject();
        transformablePayload.put(JsonAttributes.OBJECT_TYPE, DEFAULT_OBJECT_TYPE);
        transformablePayload.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        transformablePayload.put(JsonAttributes.ID, StringUtils.join(new String[]{"STATIC", TRANSACTION_ID}, "#"));
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        transformablePayload.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        transformablePayload.put(JsonAttributes.DATA_VERSION, 9999);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        transformablePayload.put(JsonAttributes.DATA, new TLJsonObject());

        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.workflowBlob(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
    }

    public TLS3WriteResultImp mockWriteResult() {
        List<WriteResultEntry> mockEntries = new ArrayList<>();
        mockEntries.add(new TLS3WriteResultEntryImpl("some-id", "success", "1"));
        return new TLS3WriteResultImp(mockEntries);
    }

    private Single<WorkflowData> mockWorkflowBlob(boolean addMpfToTransition, boolean includeSubWorkflow, boolean includeEndWorkflowMessageType, boolean includePauseMessageType, boolean includeDoneMessageType, boolean includeErrorWorkflowMessageType) {
        WorkflowData workflowData = new WorkflowData();
        workflowData.setBaseStates(new ArrayList<>());
        workflowData.setObjectTypeId("mockObjectTypeId");
        workflowData.setApplicationId("mockApplicationId");
        workflowData.setBaseWorkflowId("baseWorkflowId");
        ArrayList<WorkflowData.Transition> transitionList = new ArrayList<>();
        transitionList.add(new WorkflowData.Transition("whatever", "next", "lol", "PreciousBooty", "Unworthy", false));
        transitionList.add(new WorkflowData.Transition("Begin", "next", "eargddf", "why", "help", false));
        transitionList.add(new WorkflowData.Transition("Begin", "otherNext", "nosegddf", "what", "ayuda", true));
        if (addMpfToTransition) {
            transitionList.get(0).messageService = "IBetThisServiceDoesn'tEvenWork";
            transitionList.get(0).messageTypeFqn = "NotMYType";
        }
        if(includeSubWorkflow) {
            workflowData.setSubWorkflow(mockSubworkflowBlob());
        }
        if(includeEndWorkflowMessageType){
            workflowData.withEndMessageFlowTypeFqn("messageTypeForEndWorkflow");
            workflowData.withEndMessageFlowService("serviceForEndWorkflow");
        }
        if(includeErrorWorkflowMessageType){
            workflowData.withErrorMessageFlowTypeFqn("messageTypeForErrorWorkflow");
            workflowData.withErrorMessageFlowService("serviceForErrorWorkflow");
        }
        if (includePauseMessageType) {
            workflowData.withPauseMessageFlowTypeFqn("PauseMessageFlowType");
        }
        if (includeDoneMessageType) {
            workflowData.withDoneMessageFlowTypeFqn("doneMessageFlowType");
        }
        workflowData.setTransitions(transitionList);
        workflowData.setDescription("mockTransition");
        return Single.just(workflowData);
    }

    private SubWorkflowData mockSubworkflowBlob() {
        SubWorkflowData subWorkflowData = new SubWorkflowData();
        subWorkflowData.setSubWorkflowId("mockSubworkflowId");
        subWorkflowData.setSubStates(new ArrayList<>());
        ArrayList<SubWorkflowData.CustomTransition> customTransitionList = new ArrayList<>();
        ArrayList<SubWorkflowData.CodeSnippit> conditionCodeSnippet = new ArrayList<>();
        List<SubWorkflowData.CodeSnippit> transitionSnippet = List.of(new SubWorkflowData.CodeSnippit());
        subWorkflowData.setObjectTypeFqn("mockApp:mockObjectTypeId:v1");
        subWorkflowData.setConnectedSolution("mockConnectedSolution");
        customTransitionList.add(
                new SubWorkflowData.CustomTransition(null, "subNext",
                        "nosegddf", "who", "subHelp", "whatever",
                        "whatever", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("subWhatever", "subNextNext",
                        "nosegddf", "who", "subHelp", "whatever",
                        "whatever", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        subWorkflowData.setCustomTransitions(customTransitionList);
        return subWorkflowData;
    }

    @After
    public void clean() {

    }

    @Test
    public void testFirstTimeCallNotFoundInS3() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.empty());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> 1 == TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getInteger(JsonAttributes.SCHEMA_VERSION));
        verify(s3ClientRx, times(1)).getModeledObject(eq(S3TypeEnum.STATIC), any(), any());
    }

    @Test
    public void testFirstTimeCallIsFoundInS3() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        mpfIntermediateMessage.getMessage().setMessageProcessingId("test-workflow:automaticWorkflows-PROCESS-95e44fbc-484f-11f1-86b2-4dd15f520079");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        transformablePayload.remove(JsonAttributes.SCHEMA_ID);
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        assert(9999 == transformablePayload.getInteger(JsonAttributes.DATA_VERSION));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> response.getRequestList().getFirst().getMessageOptions().getMpfS3TagFile().isShouldAppendTag())
                .assertValue(response -> response.getRequestList().getFirst().getMessageOptions().getMpfS3TagFile().getS3Key()
                        .equals("tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000-uuid"))
                .assertValue(response -> response.getRequestList().getFirst().getMessageOptions().getMpfS3TagFile().getS3TypeEnum().
                        equals(S3TypeEnum.STATIC))
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> 1 == TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getInteger(JsonAttributes.SCHEMA_VERSION))
                .assertValue(response -> 5 == TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getInteger(JsonAttributes.DATA_VERSION));
        verify(s3ClientRx, times(1)).getModeledObject(eq(S3TypeEnum.STATIC), any(), any());
    }

    @Test
    public void testVerifyIdempotencyIfSameMessageKeyIsReplyAgain() {
        when(WorldviewWorkflowHelper.handleIdempotencyCheck(any(), any(), any(), any(), any())).thenReturn(Single.just(
                new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response ->
                        TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE.equals(response.getActionType()));
    }

    @Test
    public void testFirstTimeCallIsFoundInS3NoDataVersionOnRequest() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        transformablePayload.remove(JsonAttributes.SCHEMA_ID);
        transformablePayload.remove(JsonAttributes.DATA_VERSION);
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        assert(null == transformablePayload.getInteger(JsonAttributes.DATA_VERSION));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> 1 == TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getInteger(JsonAttributes.SCHEMA_VERSION))
                .assertValue(response -> 5 == TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getInteger(JsonAttributes.DATA_VERSION));
        verify(s3ClientRx, times(1)).getModeledObject(eq(S3TypeEnum.STATIC), any(), any());
    }

    @Test
    public void testNoBtpaResponseContinueWorkflow() {
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
    }

    @Test
    public void testBtpaTrigger() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.put(JsonAttributes.SCHEMA_ID, "schemaId");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "aNewType", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(
                        "aNewService", response.getRequestList().get(0).getMessageService()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
    }

    @Test
    public void testBtpaTrigger_withGuidAsId() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.put(JsonAttributes.SCHEMA_ID, "schemaId");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));

        TLJsonObject newTransformablePayload = new TLJsonObject();
        newTransformablePayload.put(JsonAttributes.OBJECT_TYPE, DEFAULT_OBJECT_TYPE);
        newTransformablePayload.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        newTransformablePayload.put(JsonAttributes.ID, "00000000-0000-0000-0000-000000000000");
        newTransformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        newTransformablePayload.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        newTransformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        newTransformablePayload.put(JsonAttributes.DATA, new TLJsonObject());

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, newTransformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "aNewType", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(
                        "aNewService", response.getRequestList().get(0).getMessageService()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
    }

    @Test
    public void testBtpaResponse() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
    }

    @Test
    @DisplayName("BTPA Response, If retryable exceptions occurs while updating into S3 then return the retryable exception.")
    public void testBtpaResponseUpdateS3ThrowsRetryableError() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testShema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new ConflictException("Exception while writing into S3")));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Exception while writing into S3"));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    @DisplayName("When Try.NonFatalException occurs during error transaction workflow, should return ValidationException")
    public void testErrorWorkflowTriggerWithTryNonFatalException() throws ClassNotFoundException, NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "approved");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ERROR.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(ERROR_MESSAGE, "Error from errorMessageHandler.");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ERROR.value());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(ERROR_MESSAGE,
                "Error while storing data into S3");
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        Class<?> clazz = Class.forName("com.tracelink.dnp.utils.functional.Try$NonFatalException");
        Constructor<?> constructor = clazz.getDeclaredConstructor(Throwable.class);
        constructor.setAccessible(true);
        Throwable nonFatalException = (Throwable) constructor.newInstance(new RuntimeException("Error BSTPA validation failed: S3 operation failed"));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(nonFatalException));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> {
                    return err instanceof ValidationException &&
                            err.getMessage().contains("Error BSTPA validation failed: S3 operation failed");
                });
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }


    @Test
    @DisplayName("BTPA response should retry when OptimisticLockingException occurs and rewrite S3 object with updated dataVersion")
    public void testBtpaResponseFailsWithOptimisticLockAndRewrite() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any()))
                .thenReturn(Maybe.just(existing))
                .thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new OptimisticLockingException("Exception while writing into S3")))
                .thenReturn(Single.just(mockWriteResult()));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
        verify(context.worldview().tls3(), times(2))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        verify(s3ClientRx, times(1)).getModeledObject(eq(S3TypeEnum.STATIC), any(), any());
    }

    @Test
    public void testBtpaPersistAndRepeatResponse() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "aNewType", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testBtpaResponseWithInvalidPayload() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), anyString(), any(), any()))
                .thenReturn(Single.error(new SchemaValidationException("Schema validation error.")));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Schema validation error."));

        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testBtpaResponseWithInvalidPayloadCallErrorBTPA() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false, true, false, true));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), anyString(), any(), any()))
                .thenReturn(Single.error(new SchemaValidationException("Schema validation error.")))
                .thenReturn(Single.just(mockWriteResult()));;
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(resp -> resp.getRequestList().get(0).getMessageService().equals("serviceForErrorWorkflow"))
                .assertValue(resp -> resp.getRequestList().get(0).getMessageType().equals("messageTypeForErrorWorkflow"));

        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    @DisplayName("BTPA response payload is not valid then it should call only errorBTPA, because MPFErrorHandle calls errorFact again")
    public void testBtpaResponseWithInvalidPayloadCallErrorBTPAOnly() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false, true, false, true));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), anyString(), any(), any()))
                .thenReturn(Single.error(new SchemaValidationException("Schema validation-failed.")))
                .thenReturn(Single.just(mockWriteResult()));;
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(resp -> resp.getRequestList().get(0).getMessageService().equals("serviceForErrorWorkflow"))
                .assertValue(resp -> resp.getRequestList().get(0).getMessageType().equals("messageTypeForErrorWorkflow"));

        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testBtpaResponseWithRetryExceptionCallErrorBTPA() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false, true, false, true));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), anyString(), any(), any()))
                .thenReturn(Single.error(new RetryableException("Retryable exception")))
                .thenReturn(Single.just(mockWriteResult()));;
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Retryable exception"));

        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testBtpaResponseWithNonFatalException() throws ClassNotFoundException, NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        Class<?> clazz = Class.forName("com.tracelink.dnp.utils.functional.Try$NonFatalException");
        Constructor<?> constructor = clazz.getDeclaredConstructor(Throwable.class);
        constructor.setAccessible(true);
        Throwable nonFatalException = (Throwable) constructor.newInstance(new RuntimeException("Error BSTPA validation failed"));
        when(tls3ClientRx.upsert(any(), any(), anyString(), any(), any()))
                .thenReturn(Single.error(nonFatalException));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Error BSTPA validation failed"));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testBtpaResponsePersistAndRepeatBreak() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT_BREAK.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
        verify(context.worldview().tls3(), times(2))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testBtpaResponseReprocessUnpaused() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "aNewType", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(
                        "aNewService", response.getRequestList().get(0).getMessageService()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.PENDING.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getValue(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
    }

    @Test
    public void testBtpaResponsePersistAndRepeatDone() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE);

        TLJsonObject expectedDetails = new TLJsonObject()
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value())
                .put(JsonAttributes.MESSAGE_SERVICE, "TransactionProcessingMessageService")
                .put(JsonAttributes.BASE_TRANSITION_POST_ACTION, "aNewService|aNewType");
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any())).thenReturn(expectedDetails);

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testCtpaUnpausedNoBTPA() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "Begin,null:Dev,devb3sub1");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromCTPAType");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "workflow-manager:generic-transaction-workflow:v1", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(
                        "TransactionProcessingMessageService", response.getRequestList().get(0).getMessageService()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.PENDING.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getValue(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
    }

    @Test
    public void testTransactionUnpausedWithBTPAandCTPA() throws Exception {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_COMPLETED.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "Begin,null:Dev,devb3sub1");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());

        TLJsonObject updatedFromCtpa = existing.copy();
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA).put("updatedFromCtpa", "Definitely");
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_COMPLETED.value());
        updatedFromCtpa.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()) )
                .thenReturn(Single.just(updatedFromCtpa));

        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(updatedFromCtpa));
        mpfIntermediateMessage.getMessage().setMessageType("fromCTPAType");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        transformablePayload.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_COMPLETED.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        when(WorldviewWorkflowHelper.getTransitionJavascriptSnippet(any(),any(),any(),any(),any(),any()))
                .thenReturn(Single.just(List.of(new SubWorkflowData.CodeSnippit("I am a snippet. Please don't execute me, I have a family.", List.of()))));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getValue(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));

        updatedFromCtpa.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .remove(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID);
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value());
        verify(context.worldview().tls3(), times(2))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testTransactionBTPAandCTPACallingOrder() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.PENDING.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "Begin,null:Dev,devb3sub1");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromCTPAType");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        spyHandler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "aNewType", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(
                        "aNewService", response.getRequestList().get(0).getMessageService()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.PENDING.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getValue(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));
        verify(spyHandler, times(1)).handleBtpaOperations(any(), any(), any(), any(), any(), any(), any());
        verify(spyHandler, times(1)).handleCtpaOperations(any(), any(), any(), any(), any());
        inOrder.verify(spyHandler).handleBtpaOperations(any(), any(), any(TLRequestMessageV2.class), any(TLJsonObject.class),
                any(DnpContextRx.class), any(TransactionProcessStatus.class), any(TransitionPostActionStatus.class));
        inOrder.verify(spyHandler).handleCtpaOperations(any(), any(), any(), any(), any());
    }

    @Test
    public void testCtpaResponse() {
        when(WorldviewWorkflowHelper.getTransitionJavascriptSnippet(any(),any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(new SubWorkflowData.CodeSnippit("I am a snippet. Please don't execute me, I have a family.", List.of()))));
        when(context.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, true, true, false, false));
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.WORKFLOW_SUB_STATE, "subNext");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "whatever,null:whatever,subNext");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        TLJsonObject updatedFromCtpa = existing.copy();
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA).put("updatedFromCtpa", "Definitely");
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_COMPLETED.value());
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.just(updatedFromCtpa));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .doOnEvent((response, error) -> System.out.println("response: " + response.getRequestList().get(0).getPayload()))
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals("Definitely", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getJsonObject(JsonAttributes.DATA)
                        .getValue("updatedFromCtpa").toString()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));

        verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any());
        verify(context.worldview().tls3(), times(3))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    @DisplayName("When optimistic locking error occurs during S3 update, the transaction should be rewritten with an updated dataVersion")
    public void testUpdateTransaction_rewritesWhenOptimisticLockingFails() {
        when(WorldviewWorkflowHelper.getTransitionJavascriptSnippet(any(),any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(new SubWorkflowData.CodeSnippit("I am a snippet. Please don't execute me, I have a family.", List.of()))));
        when(context.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, true, true, false, false));
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.WORKFLOW_SUB_STATE, "subNext");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "whatever,null:whatever,subNext");
        when(s3ClientRx.getModeledObject(any(), anyString(), any()))
                .thenReturn(Maybe.just(existing))
                .thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new OptimisticLockingException("Exception while writing into S3")))
                .thenReturn(Single.just(mockWriteResult()));
        TLJsonObject updatedFromCtpa = existing.copy();
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA).put("updatedFromCtpa", "Definitely");
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_COMPLETED.value());
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.just(updatedFromCtpa));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .doOnEvent((response, error) -> System.out.println("response: " + response.getRequestList().get(0).getPayload()))
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(), TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getJsonObject(JsonAttributes.DATA)
                        .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals("Definitely", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get().getJsonObject(JsonAttributes.DATA)
                        .getValue("updatedFromCtpa").toString()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()));

        verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any());
        verify(context.worldview().tls3(), times(3))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        verify(s3ClientRx, times(1)).getModeledObject(eq(S3TypeEnum.STATIC), any(), any());
    }

    @Test
    public void testCtpaResponsePayloadInvalidSchema() {
        when(WorldviewWorkflowHelper.getTransitionJavascriptSnippet(any(),any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(new SubWorkflowData.CodeSnippit("I am a snippet. Please don't execute me, I have a family.", List.of()))));
        when(context.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, true, true, false, false));
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.WORKFLOW_SUB_STATE, "subNext");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "whatever,null:whatever,subNext");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        TLJsonObject updatedFromCtpa = existing.copy();
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA).put("updatedFromCtpa", "Definitely");
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_COMPLETED.value());
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.just(updatedFromCtpa));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(mockWriteResult()))
                .thenReturn(Single.error(new SchemaValidationException("Schema validation error.")));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Schema validation error."));
        verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any());
        verify(context.worldview().tls3(), times(2))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testCtpaResponsePayloadNonFatalException() throws ClassNotFoundException, NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        when(WorldviewWorkflowHelper.getTransitionJavascriptSnippet(any(),any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(new SubWorkflowData.CodeSnippit("I am a snippet. Please don't execute me, I have a family.", List.of()))));
        when(context.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, true, true, false, false));
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.WORKFLOW_SUB_STATE, "subNext");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "whatever,null:whatever,subNext");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        TLJsonObject updatedFromCtpa = existing.copy();
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA).put("updatedFromCtpa", "Definitely");
        updatedFromCtpa.getJsonObject(JsonAttributes.DATA)
                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_COMPLETED.value());
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.just(updatedFromCtpa));
        Class<?> clazz = Class.forName("com.tracelink.dnp.utils.functional.Try$NonFatalException");
        Constructor<?> constructor = clazz.getDeclaredConstructor(Throwable.class);
        constructor.setAccessible(true);
        Throwable nonFatalException = (Throwable) constructor.newInstance(new RuntimeException("Error CTPA validation failed"));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(mockWriteResult()))
                .thenReturn(Single.error(nonFatalException));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Error CTPA validation failed"));
        verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any());
        verify(context.worldview().tls3(), times(2))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testCtpaPauseResponse() {
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(DnpContextRx.class), any(TLJsonObject.class), any(SubWorkflowData.CodeSnippit.class)))
                .thenReturn(Single.just(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                        TransactionProcessStatus.PAUSED.value())));

        when(WorldviewWorkflowHelper.getTransitionJavascriptSnippet(any(),any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(new SubWorkflowData.CodeSnippit("I am a snippet. Please don't execute me, I have a family.", List.of()))));
        when(context.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));

        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.put(JsonAttributes.SCHEMA_VERSION, 1);
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "Begin,null:Dev,devb3sub1");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.MESSAGE_SERVICE,
                "TransactionProcessingMessageService");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromCTPAType");

        //After CTPA
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId");
        when(WorldviewWorkflowHelper.calculateTransactionPauseTime(any(), any())).thenReturn(existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));
        WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    @DisplayName("In pauseTransaction, If retryable exceptions occurs while updating into S3 then return the retryable exception.")
    public void testCtpaPauseResponseWithRetryableException() {
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(DnpContextRx.class), any(TLJsonObject.class), any(SubWorkflowData.CodeSnippit.class)))
                .thenReturn(Single.just(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                        TransactionProcessStatus.PAUSED.value())));

        when(WorldviewWorkflowHelper.getTransitionJavascriptSnippet(any(),any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(new SubWorkflowData.CodeSnippit("I am a snippet. Please don't execute me, I have a family.", List.of()))));
        when(context.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));

        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.put(JsonAttributes.SCHEMA_VERSION, 1);
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "Begin,null:Dev,devb3sub1");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.MESSAGE_SERVICE,
                "TransactionProcessingMessageService");
        when(WorldviewWorkflowHelper.calculateTransactionPauseTime(any(), any())).thenReturn(existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        when(s3ClientRx.getModeledObject(any(), anyString(), any()))
                .thenReturn(Maybe.just(existing))
                .thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new ConflictException("Exception while writing into S3")));
        mpfIntermediateMessage.getMessage().setMessageType("fromCTPAType");

        //After CTPA
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId");

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Exception while writing into S3"));

        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any());
    }

    @Test
    @DisplayName("When optimistic locking error occurs during S3 update, the transaction should be rewritten with an updated dataVersion while pauseTransaction")
    public void testCtpaPauseResponseWithOptimisticLockExceptionAndReWrite() {
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(DnpContextRx.class), any(TLJsonObject.class), any(SubWorkflowData.CodeSnippit.class)))
                .thenReturn(Single.just(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                        TransactionProcessStatus.PAUSED.value())));

        when(WorldviewWorkflowHelper.getTransitionJavascriptSnippet(any(),any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(new SubWorkflowData.CodeSnippit("I am a snippet. Please don't execute me, I have a family.", List.of()))));
        when(context.javaScript().execute(anyString(), anyString(), any(), any()))
                .thenReturn(mockJavascriptResponse(true));

        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.put(JsonAttributes.SCHEMA_VERSION, 1);
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION,
                "Begin,null:Dev,devb3sub1");
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.MESSAGE_SERVICE,
                "TransactionProcessingMessageService");
        when(s3ClientRx.getModeledObject(any(), anyString(), any()))
                .thenReturn(Maybe.just(existing))
                .thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new OptimisticLockingException("Exception while writing into S3")))
                .thenReturn(Single.just(mockWriteResult()));;
        mpfIntermediateMessage.getMessage().setMessageType("fromCTPAType");

        //After CTPA
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId");

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        when(WorldviewWorkflowHelper.calculateTransactionPauseTime(any(), any())).thenReturn(existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));
        WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        verify(s3ClientRx, times(1)).getModeledObject(eq(S3TypeEnum.STATIC), any(), any());
    }

    @Test
    @DisplayName("When optimistic locking error occurs during S3 update, the transaction should be rewritten with an updated dataVersion while EndWorkflowTrigger")
    public void testEndWorkflowTriggerOptimisticLockException() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "approved");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any())).thenReturn(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        when(s3ClientRx.getModeledObject(any(), anyString(), any()))
                .thenReturn(Maybe.just(existing))
                .thenReturn(Maybe.just(existing));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new OptimisticLockingException("Exception while writing into S3")))
                .thenReturn(Single.just(mockWriteResult()));;
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        verify(s3ClientRx, times(1)).getModeledObject(eq(S3TypeEnum.STATIC), any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testEndWorkflowTrigger() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "approved");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any())).thenReturn(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        when(s3ClientRx.getModeledObject(any(), anyString())).thenReturn(Maybe.just(existing));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()));

        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testErrorWorkflowTrigger() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "approved");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ERROR.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(ERROR_MESSAGE, "Error from errorMessageHandler.");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ERROR.value());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(ERROR_MESSAGE,
                "Error from errorMessageHandler.");
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any())).thenReturn(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Error from errorMessageHandler."));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());

    }

    @Test
    public void testEndWorkflowTriggerWithTransactionDuration() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "approved");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value())
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 1000L)
                .put(JsonAttributes.IS_RESPONSE_SENT, Boolean.FALSE);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        JsonObject expectedDetails = new TLJsonObject()
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value())
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli())
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L);
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any())).thenReturn(expectedDetails);
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return expectedDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION)
                            == payloadJson.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION);
                })
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return Boolean.TRUE.equals(payloadJson.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getBoolean(JsonAttributes.IS_RESPONSE_SENT));
                });
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testSendResponseOnDoneMessageType() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false, true, true, false));
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "approved");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        when(s3ClientRx.getModeledObject(any(), anyString())).thenReturn(Maybe.just(existing));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        "doneMessageFlowType", response.getRequestList().get(0).getMessageType()));
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }


    @Test
    public void testMessageTypePresentEndWorkflow() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, true, true, false, false));
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        "messageTypeForEndWorkflow", response.getRequestList().get(0).getMessageType()));
    }

    @Test
    public void testMessageTypePresentEndWorkflowFromPaused() {
        JsonObject data = new JsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        JsonObject existing = new JsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.put(JsonAttributes.SCHEMA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        when(s3ClientRx.getModeledObject(any(), anyString())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageClass(MPFMessageClass.TRANSACTION_RESPONSE);
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, true, true, false, false));
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID,
                mpfIntermediateMessage.getMessage().getMessageProcessingId());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        "messageTypeForEndWorkflow", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getValue(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID)));

    }

    @Test
    public void testPauseTransactionWorkflowWithoutPauseMessageType() {
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        JsonObject transactionDetails = new JsonObject();
        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId");
        when(WorldviewWorkflowHelper.calculateTransactionPauseTime(any(), any())).thenReturn(transactionDetails);
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, true, false, false, false));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));
        TLJsonObject expectedTransaction = new TLJsonObject()
                .put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000")
                .put(JsonAttributes.DATA, new JsonObject().put("ExistingAttribute", "AnotherAttribute"))
                .put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever")
                .put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE)
                .put(JsonAttributes.SCHEMA_VERSION, 1)
                .put(JsonAttributes.DATA_VERSION, 5)
                .put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject()
                        .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                        .put(JsonAttributes.MESSAGE_SERVICE, "TransactionProcessingMessageService")
                        .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId"));
        //Verify CTPA was not executed
        verify(context.javaScript(), times(0))
                .execute(anyString(), anyString(), any(DnpContextRx.class), anyString());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testPauseTransactionWorkflowCalculateTransactionTimeStartPauseTime() {
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, true, false, false, false));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existingData(true)));
        JsonObject expectedDetails = new TLJsonObject()
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId")
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli()-200)
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli())
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L);
        TLJsonObject expectedTransaction = new TLJsonObject()
                .put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000")
                .put(JsonAttributes.DATA, new JsonObject().put("ExistingAttribute", "AnotherAttribute"))
                .put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever")
                .put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE)
                .put(JsonAttributes.SCHEMA_VERSION, 1)
                .put(JsonAttributes.DATA_VERSION, 5)
                .put(JsonAttributes.TRANSACTION_DETAILS, expectedDetails);
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails);
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));

        //Verify CTPA was not executed
        verify(context.javaScript(), times(0))
                .execute(anyString(), anyString(), any(DnpContextRx.class), anyString());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any());
    }


    @Test
    public void testPauseTransactionWorkflowFromBtpaWithExceptionWhileSavingIntoS3() {
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED.value());
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, true, false, false, false));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new SchemaValidationException("Schema validation error.")));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));

        JsonObject expectedDetails = new TLJsonObject()
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                .put(JsonAttributes.MESSAGE_SERVICE, "TransactionProcessingMessageService")
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId");
        when(WorldviewWorkflowHelper.calculateTransactionPauseTime(any(), any())).thenReturn(expectedDetails);
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Schema validation error."));
        TLJsonObject expectedTransaction = new TLJsonObject()
                .put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000")
                .put(JsonAttributes.DATA, new JsonObject().put("ExistingAttribute", "AnotherAttribute"))
                .put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever")
                .put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE)
                .put(JsonAttributes.SCHEMA_VERSION, 1)
                .put(JsonAttributes.DATA_VERSION, 5)
                .put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject()
                        .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                        .put(JsonAttributes.MESSAGE_SERVICE, mpfIntermediateMessage.getMessage().getMessageService())
                        .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId"));

        verify(context.javaScript(), times(0))
                .execute(anyString(), anyString(), any(DnpContextRx.class), anyString());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testPauseTransactionWorkflowWithPauseMessageTypeAndPasueMessageHandlerInvoke() {
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, payload.getMessageProcessingId());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.MESSAGE_SERVICE, mpfIntermediateMessage.getMessage().getMessageService());
        when(WorldviewWorkflowHelper.calculateTransactionPauseTime(any(), any())).thenReturn(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));
        TLJsonObject expectedTransaction = new TLJsonObject()
                .put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000")
                .put(JsonAttributes.DATA, new JsonObject().put("ExistingAttribute", "AnotherAttribute"))
                .put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever")
                .put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE)
                .put(JsonAttributes.SCHEMA_VERSION, 1)
                .put(JsonAttributes.DATA_VERSION, 5)
                .put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject()
                        .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED.value())
                        .put(JsonAttributes.MESSAGE_SERVICE, mpfIntermediateMessage.getMessage().getMessageService())
                        .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId"));
        //Verify CTPA was not executed
        verify(context.javaScript(), times(0))
                .execute(anyString(), anyString(), any(DnpContextRx.class), anyString());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testPauseWithErrorTransactionWorkflowWithoutMessageType() {
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, true, false, false, false));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        TLJsonObject expectedDetails = new TLJsonObject()
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value())
                .put(JsonAttributes.MESSAGE_SERVICE, "TransactionProcessingMessageService")
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId");
        when(WorldviewWorkflowHelper.calculateTransactionPauseTime(any(), any())).thenReturn(expectedDetails);
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));
        TLJsonObject expectedTransaction = new TLJsonObject()
                .put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000")
                .put(JsonAttributes.DATA, new JsonObject()
                        .put("ExistingAttribute", "AnotherAttribute"))
                .put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever")
                .put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE)
                .put(JsonAttributes.SCHEMA_VERSION, 1)
                .put(JsonAttributes.DATA_VERSION, 5)
                .put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject()
                        .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value())
                        .put(JsonAttributes.MESSAGE_SERVICE, mpfIntermediateMessage.getMessage().getMessageService())
                        .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId"));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testPauseWithErrorTransactionWorkflowWithMessageType() {
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED_WTH_ERROR.value());
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        TLJsonObject expectedDetails = new TLJsonObject()
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value())
                .put(JsonAttributes.MESSAGE_SERVICE, "TransactionProcessingMessageService")
                .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId");
        when(WorldviewWorkflowHelper.calculateTransactionPauseTime(any(), any())).thenReturn(expectedDetails);
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));
        TLJsonObject expectedTransaction = new TLJsonObject()
                .put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000")
                .put(JsonAttributes.DATA, new JsonObject()
                        .put("ExistingAttribute", "AnotherAttribute"))
                .put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever")
                .put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE)
                .put(JsonAttributes.SCHEMA_VERSION, 1)
                .put(JsonAttributes.DATA_VERSION, 5)
                .put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject()
                        .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.PAUSED_WTH_ERROR.value())
                        .put(JsonAttributes.MESSAGE_SERVICE, mpfIntermediateMessage.getMessage().getMessageService())
                        .put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, "mockedMessageProcessingId"));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testSuccess_CtpaExplicitTermination() {
        TLJsonObject mockedPayloadAfterCtpa = transformablePayload.copy();
        mockedPayloadAfterCtpa.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any())).thenReturn(mockedPayloadAfterCtpa.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.just(mockedPayloadAfterCtpa));
        mpfIntermediateMessage.getMessage().setMessageClass(MPFMessageClass.TRANSACTION_RESPONSE);
        mpfIntermediateMessage.getMessage().setMessageType("test-workflow:some-btpa-response:v1");
        SingleMessageImpl<TLJsonObject> message = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
        TLDeciderReturnV2 deciderResponse = new TLDeciderReturnV2();
        List<SubWorkflowData.CodeSnippit> snippets = new ArrayList<>();
        snippets.add(new SubWorkflowData.CodeSnippit("hi1", new ArrayList<>()));
        snippets.add(new SubWorkflowData.CodeSnippit("hi2", new ArrayList<>()));
        snippets.add(new SubWorkflowData.CodeSnippit("hi3", new ArrayList<>()));
        handler.executeCtpaList(message, deciderMessage, transformablePayload, context, snippets, deciderResponse)
                .test()
                .assertNoErrors();
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokeTransitionMessage(any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testFailure_CtpaFatalError() {
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.error(new RuntimeException("CTPA FAILED")));
        SingleMessageImpl<TLJsonObject> message = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
        TLDeciderReturnV2 deciderResponse = new TLDeciderReturnV2();
        List<SubWorkflowData.CodeSnippit> snippets = new ArrayList<>();
        snippets.add(new SubWorkflowData.CodeSnippit("hi", new ArrayList<>()));
        handler.executeCtpaList(message, deciderMessage, transformablePayload, context, snippets, deciderResponse)
                .test()
                .assertError(err -> err.getMessage().contains("CTPA FAILED"));
    }

    @Test
    public void testSuccess_CtpaFatalErrorCallErrorMessageType() {
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.error(new BadRequestException("CTPA FAILED")));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false, true, false, true));
        SingleMessageImpl<TLJsonObject> message = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
        TLDeciderReturnV2 deciderResponse = new TLDeciderReturnV2();
        List<SubWorkflowData.CodeSnippit> snippets = new ArrayList<>();
        snippets.add(new SubWorkflowData.CodeSnippit("hi", new ArrayList<>()));
        handler.executeCtpaList(message, deciderMessage, transformablePayload, context, snippets, deciderResponse)
                .test()
                .assertNoErrors()
                .assertValue(resp -> resp.getMessageType().equals("messageTypeForErrorWorkflow"))
                .assertValue(resp -> resp.getMessageService().equals("serviceForErrorWorkflow"));
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(2));
        WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testSuccess_CtpaRetryErrorCallErrorMessageType() {
        when(WorldviewWorkflowHelper.executeCustomTransitionPostAction(any(), any(), any()))
                .thenReturn(Single.error(new RetryableException("Retryable exception")));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false, true, false, true));
        SingleMessageImpl<TLJsonObject> message = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
        TLDeciderReturnV2 deciderResponse = new TLDeciderReturnV2();
        List<SubWorkflowData.CodeSnippit> snippets = new ArrayList<>();
        snippets.add(new SubWorkflowData.CodeSnippit("hi", new ArrayList<>()));
        handler.executeCtpaList(message, deciderMessage, transformablePayload, context, snippets, deciderResponse)
                .test()
                .assertError(err -> err.getMessage().contains("Retryable exception"));
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testFailure_btpaPersistAndRepeatMaxIterationReached_default() {
        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");

        Map<String, String> contextVariables = mpfIntermediateMessage.getMessage().getContextVariables();
        contextVariables.put(BTPA_REPEAT_COUNT, "100");
        mpfIntermediateMessage.getMessage().setContextVariables(contextVariables);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        transformablePayload.remove(JsonAttributes.SCHEMA_ID);
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Maximum number of BTPA repeats exceeded"));
    }

    @Test
    public void testFailure_btpaPersistAndRepeatMaxIterationReached_configured() {
        when(context.configuration().getValue(any(), any(), eq(Integer.class))).thenReturn(5);

        TLJsonObject data = new TLJsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        data.put(JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());
        TLJsonObject existing = new TLJsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "testSchema");
        existing.put(JsonAttributes.DATA_VERSION, 1);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.BASE_TRANSITION_POST_ACTION,
                "aNewService|aNewType");
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(existing));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");

        Map<String, String> contextVariables = mpfIntermediateMessage.getMessage().getContextVariables();
        contextVariables.put(BTPA_REPEAT_COUNT, "5");
        mpfIntermediateMessage.getMessage().setContextVariables(contextVariables);
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        transformablePayload.remove(JsonAttributes.SCHEMA_ID);
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(
                JsonAttributes.TRANSITION_POST_ACTION_STATUS, TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.value());

        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains("Maximum number of BTPA repeats exceeded"));
    }

    private Single<String> mockJavascriptResponse(boolean success) {
        return Single.just(Boolean.toString(success));
    }

    private JsonObject existingData(boolean transactionProcessing) {
        JsonObject data = new JsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        JsonObject existing = new JsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        existing.put(JsonAttributes.SCHEMA_VERSION, 1);
        existing.put(JsonAttributes.DATA_VERSION, 5);
        existing.put(JsonAttributes.OBJECT_TYPE, "baseObjectType");
        existing.put(JsonAttributes.SUB_TYPE, "subType");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        if (transactionProcessing) {
            existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli()-200)
                    .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli())
                    .put(JsonAttributes.TRANSACTION_PAUSED_DURATION, Instant.now().toEpochMilli()+100)
                    .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L);
        }
        return existing;
    }
}
