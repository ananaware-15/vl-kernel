package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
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

import org.apache.commons.lang3.StringUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.Map;
import java.util.Objects;

import io.reactivex.Single;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.END_OF_WORKFLOW;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.spy;

/**
 * Created by jlamendola on 08Feb2023
 */
@PrepareForTest({JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MessageUtils.class})
@RunWith(PowerMockRunner.class)
public class TransactionWorkflowRuntimeMainHandlerV1Test extends MPFTestBaseHelper {
    private TransactionWorkflowRuntimeMainHandlerV1 handler;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private TransformablePayload transformablePayload;
    private DnpContextRx context = mock(DnpContextRx.class);
    private final Headers headers = mock(Headers.class);
    private final EventHeaders eventHeaders = mock(EventHeaders.class);
    private final S3ClientRx s3ClientRx = mock(S3ClientRx.class);
    private final String DEFAULT_OBJECT_TYPE = "appname:objectType";
    private static RedisClient redisClient;
    private static MessageHeaders messageHeaders;
    private static TransportClientRx transportClient;
    private static MessageClientRx messageClient;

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
        when(context.worldview()).thenReturn(mock(WorldviewClientRx.class));
        when(context.worldview().s3()).thenReturn(s3ClientRx);
        transportClient = spy(TransportClientRx.class);
        Mockito.when(context.transport()).thenReturn(transportClient);
        messageHeaders = mock(MessageHeaders.class);
        when(messageHeaders.contextualOwner()).thenReturn("mockContextualOwnerId");
        messageClient = mock(MessageClientRx.class);
        when(context.transport().messages()).thenReturn(messageClient);
        when(messageClient.getMpfVersion()).thenReturn(MPFVersion.V2);
        when(headers.message()).thenReturn(messageHeaders);

        Message message = new Message()
                .withPayloadSchemaName(DEFAULT_OBJECT_TYPE + ":v1.json")
                .withMessageType(MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        transformablePayload = new TransformablePayload();
        transformablePayload.keyValues.put("test", "field");

        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_WORKFLOW_VERSION_HASH), anyList()))
                .thenReturn(Single.just(Map.of("mockContextualOwnerId:" + DEFAULT_OBJECT_TYPE, "mockWorkflowVersionId",
                        WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
        when(redisClient.rxGetMultiHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyList())).thenReturn(Single.just(Map.of("mockWorkflowVersionId", TLDBTestUtils.messageflowBlob(),
                WorldviewWorkflowHelper.REDIS_REBUILD_FLAG, "false")));
    }

    @After
    public void clean() {

    }

    @Test
    public void testFirstTimeCall() {
        assertTrue(Objects.isNull(mpfIntermediateMessage.getMessage().getMessageFlow()));
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getMessageFlow()))
                .assertValue(response -> StringUtils.equals(
                        BEGIN_STATE, mpfIntermediateMessage.getMessage().getMessageFlow().getCurrentBaseState()))
                .assertValue(response -> StringUtils.equals(
                        MPF_MESSAGE_FLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        DEFAULT_OBJECT_TYPE, mpfIntermediateMessage.getMessage().getMessageFlow().getWorkflowObjectType()));
    }

    @Test
    public void testNoBstpaResponseContinueWorkflow() {
        mpfIntermediateMessage.getMessage().setMessageFlow(new TLMessageFlowState()
                .withWorkflowObjectType(DEFAULT_OBJECT_TYPE)
                .withCurrentBaseState("whatever"));
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getMessageFlow()))
                .assertValue(response -> StringUtils.equals(
                        "whatever", mpfIntermediateMessage.getMessage().getMessageFlow().getCurrentBaseState()))
                .assertValue(response -> StringUtils.equals(
                        MPF_MESSAGE_FLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        DEFAULT_OBJECT_TYPE, mpfIntermediateMessage.getMessage().getMessageFlow().getWorkflowObjectType()));
    }

    @Test
    public void testBstpaTrigger() {
        mpfIntermediateMessage.getMessage().setMessageFlow(new TLMessageFlowState()
                .withMessageSentForBstpa("aNewService|aNewType")
                .withWorkflowObjectType(DEFAULT_OBJECT_TYPE)
                .withCurrentBaseState("whatever"));
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getMessageFlow()))
                .assertValue(response -> StringUtils.equals(
                        "whatever", mpfIntermediateMessage.getMessage().getMessageFlow().getCurrentBaseState()))
                .assertValue(response -> StringUtils.equals(
                        "aNewType", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(
                        "aNewService", response.getRequestList().get(0).getMessageService()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        DEFAULT_OBJECT_TYPE, mpfIntermediateMessage.getMessage().getMessageFlow().getWorkflowObjectType()));
    }

    @Test
    public void testBstpaResponse() {
        mpfIntermediateMessage.getMessage().setMessageFlow(new TLMessageFlowState()
                .withMessageSentForBstpa("aNewService|aNewType")
                .withWorkflowObjectType(DEFAULT_OBJECT_TYPE)
                .withCurrentBaseState("whatever"));
        mpfIntermediateMessage.getMessage().setMessageType("fromBSTPAType");
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getMessageFlow()))
                .assertValue(response -> StringUtils.equals(
                        "whatever", mpfIntermediateMessage.getMessage().getMessageFlow().getCurrentBaseState()))
                .assertValue(response -> StringUtils.equals(
                        MPF_MESSAGE_FLOW_MESSAGE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(mpfIntermediateMessage.getMessage().getMessageFlow().getMessageSentForBstpa()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        DEFAULT_OBJECT_TYPE, mpfIntermediateMessage.getMessage().getMessageFlow().getWorkflowObjectType()));
    }

    @Test
    public void testEndWorkflowResponse() {
        mpfIntermediateMessage.getMessage().setMessageFlow(new TLMessageFlowState()
                .withWorkflowObjectType(DEFAULT_OBJECT_TYPE)
                .withCurrentBaseState(END_OF_WORKFLOW));
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getMessageFlow()))
                .assertValue(response -> StringUtils.equals(
                        END_OF_WORKFLOW, mpfIntermediateMessage.getMessage().getMessageFlow().getMessageSentForBstpa()))
                .assertValue(response -> StringUtils.equals(
                        "mockEndMessageFlowTypeFqn", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(
                        "mockEndMessageFlowService", response.getRequestList().get(0).getMessageService()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        DEFAULT_OBJECT_TYPE, mpfIntermediateMessage.getMessage().getMessageFlow().getWorkflowObjectType()));
    }
}
