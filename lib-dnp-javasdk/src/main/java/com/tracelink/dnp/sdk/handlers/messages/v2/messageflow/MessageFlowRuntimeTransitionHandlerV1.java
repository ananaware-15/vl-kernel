package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageFlowState;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.redis.RedisClient;

import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Objects;

import io.reactivex.Single;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.END_OF_WORKFLOW;

/**
 * MessageFlow runtime layer
 * Created by jlamendola on 09Nov2022
 */
public class MessageFlowRuntimeTransitionHandlerV1 implements TLMessageFlowRuntimeHandlerRx
        <SingleMessage<? extends TLObject>> {

    private RedisClient redisClient;

    /**
     * Allows the runtime handler to be initialized with a RedisClient.
     *
     * @param client RedisClient
     * @return itself
     */
    public MessageFlowRuntimeTransitionHandlerV1 withRedisClient(RedisClient client) {
        this.redisClient = client;
        return this;
    }

    @Override
    public Single<TLDeciderReturnV2> processMessage(
            DnpContextRx context, SingleMessage<? extends TLObject> message) {
        context.log().debug("MESSAGE FLOW RUNTIME transition handler this time");

        MessageFlowState mfStatus = ((PayloadWrapperImpl<?>) message.getPayloadWrapper()).getMessageFlowState();
        return Objects.isNull(mfStatus) ? Single.error(new BadRequestException(
                "Message flow transition handler invoked with null MessageFlowState"))
                : transitionMessageFlow(context, mfStatus)
                .flatMap(updatedStatus -> {
                    context.log().debug("MF Status after next states: {}", updatedStatus);
                    ((PayloadWrapperImpl<?>) message.getPayloadWrapper()).updateMessageFlowState(updatedStatus);
                    if (StringUtils.equals(END_OF_WORKFLOW, updatedStatus.getCurrentBaseState())) {
                        return endOfWorkflow(context, message);
                    } else {
                        return continueWorkflow(context, message);
                    }
                })
                .map(serviceTypePair -> formatMessageFlowReturn(context, message, serviceTypePair));
    }

    @Override
    public void preCommitHook(List<Pair<String, String>> list) {
        // Default implementation: no-ops
    }

    /**
     * Transitions a message flow to the next state.
     *
     * @param context    DNP Context
     * @param mfStatus   Current state information
     * @return Updated state information
     */
    private Single<MessageFlowState> transitionMessageFlow(DnpContextRx context, MessageFlowState mfStatus) {
        context.log().debug("MF Status after fetch: {}", mfStatus);
        return WorldviewWorkflowHelper.getWorkflowTypeAndVersion(
                context, mfStatus.getWorkflowObjectType(), redisClient, false)
                .flatMap(versionAndType -> StringUtils.isEmpty(versionAndType.getLeft())
                        ? handleNoWfVersionFound(context, mfStatus)
                        : WorldviewWorkflowHelper.getNextStatesInWorkflowFromRedis(
                        context, versionAndType.getLeft(), mfStatus.getCurrentBaseState(),
                        mfStatus.getCurrentSubState(), versionAndType.getRight(), redisClient))
                .map(nextStates -> {
                    if (nextStates.isEmpty()) {
                        context.log().debug("MF NO NEXT STATE WE'RE DONE");
                        mfStatus.setCurrentBaseState(END_OF_WORKFLOW);
                    } else {
                        //TODO TL-3066 add pause logic if there's more than one state in the list.
                        // assume the first state in the list is the next state.
                        context.log().debug("Get next state result: {}", nextStates);
                        WorkflowUtils.WorkflowState nextState = nextStates.get(0);
                        mfStatus.setCurrentBaseState(nextState.getBaseState());
                        mfStatus.setCurrentSubState(nextState.getSubState());
                    }
                    return mfStatus;
                });
    }

    /**
     * Handles the error that a workflow wasn't found for a message flow that was triggered.
     *
     * @param context DNP context
     * @param mfStatus Message flow info
     * @return Error that the workflow is missing
     */
    private Single<List<WorkflowUtils.WorkflowState>> handleNoWfVersionFound(
            DnpContextRx context, MessageFlowState mfStatus) {
        String cacheKey = String.join(
                ":", context.headers().event().contextualOwner(), mfStatus.getWorkflowObjectType());
        context.log().error("No workflow version found in cache for company/prometheus:object [{}]"
                        + " - Terminating message flow.", cacheKey);
        return Single.error(new NotFoundException("No workflow version found in cache for message flow: "
                + cacheKey));
    }

    /**
     * Put the message flow status in S3 and then send a request to the next handler.
     * Can be a BSTPA if one exists, or decider response to self otherwise.
     *
     * @param context DNP context
     * @param message Where to send the payload next
     * @return Pair of message service, message type
     */
    private Single<Pair<String, String>> continueWorkflow(
            DnpContextRx context, SingleMessage<? extends TLObject> message) {
        context.log().debug("Message flow for {} is continuing...", message.getMessageProcessingId());
        //TODO TL-3068 Add logic to determine if BSTPA exists and set message type/service accordingly.
        return Single.just(
                Pair.of(message.getPayloadWrapper().getMessageService(), MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE));
    }

    /**
     * Message flow is ending, return a message back main handler which will invoke calling application.
     *
     * @param context DNP context
     * @param message object payload
     * @return Pair of message service, message type
     */
    private Single<Pair<String, String>> endOfWorkflow(
            DnpContextRx context, SingleMessage<? extends TLObject> message) {
        context.log().debug("Message flow for {} is ENDING!!", message.getMessageProcessingId());
        return Single.just(
                Pair.of(message.getPayloadWrapper().getMessageService(), MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE));
    }

    /**
     * Formats the response going out for MessageFlow after a transition.
     *
     * @param context         DNP context
     * @param message         request message
     * @param serviceTypePair Where to send MF next
     * @return Response
     */
    private static TLDeciderReturnV2 formatMessageFlowReturn(
            DnpContextRx context, SingleMessage<? extends TLObject> message, Pair<String, String> serviceTypePair) {
        context.log().debug("Where is MF going now? : {}=|={}",
                serviceTypePair.getLeft(), serviceTypePair.getRight());
        //DECIDER_RESPONSE here to main handler to continue workflow or to send message to end workflow handler.
        // If BSTPA is being invoked, check message type and update action to SEND_REQUEST accordingly.
        TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
        deciderMessage.setMessageService(serviceTypePair.getLeft());
        deciderMessage.setMessageType(serviceTypePair.getRight());
        deciderMessage.setPayload(message.getPayload());
        TLDeciderReturnV2 response = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                .withRequest(deciderMessage);
        if (!StringUtils.equals(MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE, serviceTypePair.getRight())) {
            //TODO TL-3068 If the BSTPA is being invoked, use SEND_REQUEST instead. Otherwise, return to main handler.
            // If pause happens, something else happens entirely.
            response.withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        }
        context.log().debug("End processing for MF ID: " + message.getMessageProcessingId());
        return response;
    }
}
