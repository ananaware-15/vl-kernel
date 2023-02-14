package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageFlowState;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.List;
import java.util.Objects;

import io.reactivex.Single;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.END_OF_WORKFLOW;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Created by jlamendola on 08Feb2023
 */
@PrepareForTest({JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MessageUtils.class,
WorldviewWorkflowHelper.class})
@RunWith(PowerMockRunner.class)
public class MessageFlowRuntimeTransitionHandlerV1Test extends MPFTestBaseHelper {
    private MessageFlowRuntimeTransitionHandlerV1 handler;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private DnpContextRx context = mock(DnpContextRx.class);
    private final Headers headers = mock(Headers.class);
    private final EventHeaders eventHeaders = mock(EventHeaders.class);
    private final S3ClientRx s3ClientRx = mock(S3ClientRx.class);
    private final String DEFAULT_OBJECT_TYPE = "appname:objectType";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MessageFlowRuntimeTransitionHandlerV1Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MessageFlowRuntimeTransitionHandlerV1Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
    }

    public void init() {
        super.init();
        context = mock(DnpContextRx.class);
        handler = new MessageFlowRuntimeTransitionHandlerV1();
        ContextLogger logger = mock(ContextLogger.class);
        when(context.log()).thenReturn(logger);
        when(context.headers()).thenReturn(headers);
        when(context.headers().event()).thenReturn(eventHeaders);
        when(context.worldview()).thenReturn(mock(WorldviewClientRx.class));
        when(context.worldview().s3()).thenReturn(s3ClientRx);

        PowerMockito.mockStatic(WorldviewWorkflowHelper.class);
        when(WorldviewWorkflowHelper.getWorkflowTypeAndVersion(any(), anyString(), any(), anyBoolean()))
                .thenReturn(Single.just(Pair.of("wfVersion", "BASE_WORKFLOW")));
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflowFromRedis(any(), any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState)));


        Message message = new Message()
                .withPayloadSchemaName(DEFAULT_OBJECT_TYPE + ":v1.json")
                .withMessageFlow(new MessageFlowState().withWorkflowObjectType(DEFAULT_OBJECT_TYPE)
                        .withCurrentBaseState("whatever"));
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
    }

    @After
    public void clean() {

    }

    @Test
    public void testBasicTransitionNoBstpa() {
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getMessageFlow()))
                .assertValue(response -> StringUtils.equals(
                        "next", mpfIntermediateMessage.getMessage().getMessageFlow().getCurrentBaseState()))
                .assertValue(response -> StringUtils.equals(
                        MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        DEFAULT_OBJECT_TYPE, mpfIntermediateMessage.getMessage().getMessageFlow().getWorkflowObjectType()));
    }

    @Test
    public void testEndWorkflow() {
        when(WorldviewWorkflowHelper.getNextStatesInWorkflowFromRedis(any(), any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of()));
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getMessageFlow()))
                .assertValue(response -> StringUtils.equals(
                        END_OF_WORKFLOW, mpfIntermediateMessage.getMessage().getMessageFlow().getCurrentBaseState()))
                .assertValue(response -> StringUtils.equals(
                        MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        DEFAULT_OBJECT_TYPE, mpfIntermediateMessage.getMessage().getMessageFlow().getWorkflowObjectType()));
    }

    //TODO TL-3068 un-ignore (add end message flow type mocks)
    @Ignore
    @Test
    public void testBasicTransitionUseBstpa() {
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getMessageFlow()))
                .assertValue(response -> StringUtils.equals(
                        "next", mpfIntermediateMessage.getMessage().getMessageFlow().getCurrentBaseState()))
                .assertValue(response -> StringUtils.equals(
                        //TODO TL-3068 mock bstpa type
                        "type", response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.SEND_REQUEST.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(
                        DEFAULT_OBJECT_TYPE, mpfIntermediateMessage.getMessage().getMessageFlow().getWorkflowObjectType()));
    }

    //TODO TL-3066 Unignore for pause flow implementation
    @Ignore
    @Test
    public void testMoreThanOneTransitionPause() {
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextState2 = new WorkflowUtils.WorkflowState("another", "anotherDisplay");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflowFromRedis(
                any(), anyString(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Single.just(List.of(nextState, nextState2)));
        SingleMessageImpl<TLObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors();
    }



}
