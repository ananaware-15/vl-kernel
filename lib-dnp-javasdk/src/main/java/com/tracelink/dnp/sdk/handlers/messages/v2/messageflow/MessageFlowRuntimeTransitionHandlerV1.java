package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageFlowState;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.redis.RedisClient;

import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.END_OF_WORKFLOW;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.INVALID_TRANSITION;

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
                : transitionMessageFlow(context, mfStatus, message)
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

    /**
     * Transitions a message flow to the next state.
     *
     * @param context    DNP Context
     * @param mfStatus   Current state information
     * @return Updated state information
     */
    private Single<MessageFlowState> transitionMessageFlow(
            DnpContextRx context, MessageFlowState mfStatus, SingleMessage<? extends TLObject> message) {
        context.log().debug("MF Status after fetch: {}", mfStatus);
        return WorldviewWorkflowHelper.getWorkflowTypeAndVersion(
                        context, mfStatus.getWorkflowObjectType(), redisClient, false)
                .flatMap(versionAndType -> StringUtils.isEmpty(versionAndType.getLeft())
                        ? handleNoWfVersionFound(context, mfStatus)
                        : WorldviewWorkflowHelper.getNextStatesInWorkflowFromRedis(
                                context, versionAndType.getLeft(), mfStatus.getCurrentBaseState(),
                                mfStatus.getCurrentSubState(), versionAndType.getRight(), redisClient))
                .flatMap(nextStates -> {
                    if (nextStates.isEmpty()) {
                        context.log().debug("MF NO NEXT STATE WE'RE DONE");
                        mfStatus.setCurrentBaseState(END_OF_WORKFLOW);
                        return Single.just(mfStatus);
                    } else {
                        context.log().debug("Get next state result: {}", nextStates);
                        //TODO TL-3078 Add javascript condition snippet support
                        return evaluateTransitionConditions(context, message, mfStatus, nextStates)
                                .flatMap(list -> {
                                    context.log().debug("List of condition results: {}", list.toString());
                                    //TODO TL-3066 add pause logic if there's zero or more than one state in the list.
                                    return 1 != list.size() ? Single.error(new BadRequestException(
                                            "0 or more than 1 condition evaluated true"))
                                            : performTransition(context, mfStatus, list.get(0))
                                                    .flatMap(result -> Single.just(mfStatus));
                                });
                    }
                });
    }

    /**
     * Calls the interactive workflow post-transition logic for a MessageFlow transition.
     *
     * @param context   DNP Context
     * @param mfStatus  Status to update
     * @param condition To-State information
     * @return True if handler execution successful
     */
    private Single<Boolean> performTransition(
            DnpContextRx context, MessageFlowState mfStatus, CommonConditionV1 condition) {
        mfStatus.setCurrentBaseState(condition.getData().getToState().getBaseState());
        mfStatus.setCurrentSubState(condition.getData().getToState().getSubState());
        return WorldviewWorkflowHelper.startTransition(condition, context, redisClient);
    }

    /**
     * For a list of possible next states, perform the interactive workflow condition flow on all of them.
     * The idea is one of these returns true, and that's the true next state. If 0 or more than 1 do, MF is paused.
     *
     * @param context    DNP Context
     * @param message    Object payload info
     * @param mfStatus   current state info
     * @param nextStates next state info list
     * @return List of (hopefully 1) successfully condition
     */
    private Single<List<CommonConditionV1>> evaluateTransitionConditions(
            DnpContextRx context, SingleMessage<? extends TLObject> message, MessageFlowState mfStatus,
            List<WorkflowUtils.WorkflowState> nextStates) {
        List<CommonConditionV1> successConditions = new ArrayList<>();
        return Observable.fromIterable(nextStates)
                .flatMapCompletable(nextState -> {
                    CommonConditionV1 condition = new CommonConditionV1();
                    return invokeConditionHandler(context, condition, message, mfStatus, nextState)
                            .flatMapCompletable(success -> {
                                if (success) {
                                    successConditions.add(condition);
                                }
                                return Completable.complete();
                            });
                }).andThen(Single.defer(() -> Single.just(successConditions)));
    }

    /**
     * Calls the condition event handler the same way as an interactive workflow.
     *
     * @param context   DNP context
     * @param condition Condition object passed into transition event handling later
     * @param message   Payload information
     * @param mfStatus  Current state
     * @param nextState Next state to evaluate
     * @return True if successful, false if unsuccessful (if 2 or more are true, pause).
     */
    private Single<Boolean> invokeConditionHandler(
            DnpContextRx context, CommonConditionV1 condition, SingleMessage<? extends TLObject> message,
            MessageFlowState mfStatus, WorkflowUtils.WorkflowState nextState) {
        condition.withId(message.getMessageProcessingId())
                .withData(new Data()
                        .withObjectType(mfStatus.getWorkflowObjectType())
                        .withPayloadRef(Json.encode(message.getPayload()))
                        .withFromState(new WorkflowState()
                                .withBaseState(mfStatus.getCurrentBaseState())
                                .withSubState(mfStatus.getCurrentSubState()))
                        .withToState(new WorkflowState()
                                .withBaseState(nextState.getBaseState())
                                .withSubState(nextState.getSubState())));
        //The Begin transition has no conditions, and can only transition to 1 state.
        //The code needs to execute this far to populate the condition object for the transition handling.
        return StringUtils.equals(BEGIN_STATE, mfStatus.getCurrentBaseState()) ? Single.just(true)
                : WorldviewWorkflowHelper.sendConditionEvent(context, condition, redisClient)
                .andThen(Single.just(true))
                .onErrorResumeNext(error -> StringUtils.equals(INVALID_TRANSITION, error.getMessage())
                        ? Single.just(false) : Single.error(error));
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
