package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.workflowmanager.messageflowpayloadv2.Data;
import com.tracelink.dnp.pojos.workflowmanager.messageflowpayloadv2.MessageFlowStatus;
import com.tracelink.dnp.pojos.workflowmanager.messageflowpayloadv2.WorkflowManagerMessageFlowPayloadV2;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.parser.Json;

import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import io.reactivex.Single;

import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;

/**
 * MessageFlow runtime layer
 * Created by jlamendola on 09Nov2022
 */
public class MessageFlowRuntimeTransitionHandlerV1 implements TLDeciderMessageHandlerRxV2
        <SingleMessage<? extends TLObject>> {
    private static final String END_OF_WORKFLOW = "Workflow Processing: End of Workflow (no next state)";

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
        context.log().info("MESSAGE FLOW RUNTIME");
        context.log().info("Message processing ID: " + message.getMessageProcessingId());
        context.log().info("Message: " + message.getPayload().toString());
        context.log().info("MessageWrapper: " + message.getPayloadWrapper().toString());

        String payloadSchemaName = message.getPayloadWrapper().getPayloadSchemaName();
        context.log().info("Payload schema name: " + payloadSchemaName);
        //Chop off the ':v1.json' in a safe way
        String[] objectTypeParts = payloadSchemaName.split(":");
        String objectType = objectTypeParts.length >= 2
                ? String.join(":", objectTypeParts[0], objectTypeParts[1])
                : payloadSchemaName;

        return fetchMessageFlowStatusFromS3(context, message)
                .flatMap(mfStatus -> transitionMessageFlow(context, objectType, mfStatus))
                .flatMap(updatedStatus -> {
                    context.log().info("MF Status after next states: " + updatedStatus);
                    if (StringUtils.equals(END_OF_WORKFLOW,
                            updatedStatus.getData().getStatus().getCurrentBaseState())) {
                        return endOfWorkflow(context, message);
                    } else {
                        return continueWorkflow(context, updatedStatus, message);
                    }
                })
                .map(serviceTypePair -> formatMessageFlowReturn(context, message, serviceTypePair));
    }

    /**
     * Looks at S3 to see if a message flow exists for this payload. If not, create a new one with a Begin state.
     *
     * @param context DNP Context
     * @param message Incoming message
     * @return Status from S3 or new Begin status
     */
    private static Single<WorkflowManagerMessageFlowPayloadV2> fetchMessageFlowStatusFromS3(
            DnpContextRx context, SingleMessage<? extends TLObject> message) {
        return context.worldview().s3().getUnmodeledObjectAsBytes(
                        S3TypeEnum.EPHEMERAL, message.getMessageProcessingId())
                .map(mfStatusBytes -> {
                    String status = new String(mfStatusBytes, StandardCharsets.UTF_8);
                    context.log().info("String from S3: " + status);
                    return status;
                })
                .flatMap(mfStatusString -> Json.decodeValue(
                        mfStatusString, WorkflowManagerMessageFlowPayloadV2.class).toMaybe())
                .switchIfEmpty(Single.just(new WorkflowManagerMessageFlowPayloadV2()
                        .withData(new Data()
                                .withId(message.getMessageProcessingId())
                                .withPayload(message.getPayload().toString())
                                .withIsPaused(false)
                                .withStatus(new MessageFlowStatus()
                                        .withCurrentBaseState(BEGIN_STATE)))));
    }

    /**
     * Transitions a message flow to the next state.
     *
     * @param context DNP Context
     * @param objectType Object type FQN
     * @param mfStatus Current state information
     * @return Updated state information
     */
    private Single<WorkflowManagerMessageFlowPayloadV2> transitionMessageFlow(
            DnpContextRx context, String objectType, WorkflowManagerMessageFlowPayloadV2 mfStatus) {
        context.log().info("MF Status after fetch: " + mfStatus);
        return WorldviewWorkflowHelper.getWorkflowTypeAndVersion(context, objectType, redisClient, false)
                .flatMap(versionAndType -> WorldviewWorkflowHelper.getNextStatesInWorkflowFromRedis(
                        context, versionAndType.getLeft(),
                        mfStatus.getData().getStatus().getCurrentBaseState(),
                        mfStatus.getData().getStatus().getCurrentSubState(), versionAndType.getRight(),
                        redisClient))
                .map(nextStates -> {
                    if (nextStates.isEmpty()) {
                        context.log().info("MF NO NEXT STATE WE'RE DONE");
                        mfStatus.getData().getStatus().setCurrentBaseState(END_OF_WORKFLOW);
                    } else {
                        //TODO TL-3066 add pause logic if there's more than one state in the list.
                        // assume the first state in the list is the next state.
                        context.log().info("Get next state result: " + nextStates);
                        WorkflowUtils.WorkflowState nextState = nextStates.get(0);
                        mfStatus.getData().getStatus().setCurrentBaseState(nextState.getBaseState());
                        mfStatus.getData().getStatus().setCurrentSubState(nextState.getSubState());
                    }
                    return mfStatus;
                });
    }

    /**
     * PLACEHOLDER.
     *
     * @param context DNP context
     * @param message request message
     * @param serviceTypePair Where to send MF next
     * @return Response
     */
    private static TLDeciderReturnV2 formatMessageFlowReturn(
            DnpContextRx context, SingleMessage<? extends TLObject> message, Pair<String, String> serviceTypePair) {
        context.log().info("Where is MF going now? : " + serviceTypePair.getLeft() + "=|="
                + serviceTypePair.getRight());
        //Initialize blank decider response that may optionally be populated later if not being paused.
        TLDeciderReturnV2 response = new TLDeciderReturnV2()
                //TODO DECIDER_RESPONSE should be switched to SEND_REQUEST when MessageFlow has all features implemented
                // except when it's being paused.
                // It should be SEND_REQUEST to either itself, a BSTPA, or end messageflow handler.
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        //TODO When End message flow and pause are both implemented, the message will always be
        // sending a response to somewhere so there will no longer be an 'if' and it can always assume
        // the pair will have the correct destination.
        if (StringUtils.isNotEmpty(serviceTypePair.getLeft())) {
            TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
            deciderMessage.setMessageService(serviceTypePair.getLeft());
            deciderMessage.setMessageType(serviceTypePair.getRight());
            deciderMessage.setPayload(message.getPayload());
            response.withRequest(deciderMessage);
            response.withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        } else {
            response.withRequest(new TLRequestMessageV2());
        }
        context.log().info("End processing for MF ID: " + message.getMessageProcessingId());
        return response;
    }

    /**
     * Put the message flow status in S3 and then send a request to the next handler.
     * Can be a BSTPA if one exists, or decider response to self otherwise.
     *
     * @param context DNP context
     * @param updatedStatus Message flow state
     * @param message Where to send the payload next
     * @return Pair of message service, message type
     */
    private Single<Pair<String, String>> continueWorkflow(
            DnpContextRx context, WorkflowManagerMessageFlowPayloadV2 updatedStatus,
            SingleMessage<? extends TLObject> message) {
        //TODO TL-3068 Add logic to determine if BSTPA exists and set message type/service accordingly.
        return context.worldview().s3().putUnmodeledObjectAsBytes(
                S3TypeEnum.EPHEMERAL, updatedStatus.getData().getId(),
                Json.encode(updatedStatus).get().getBytes())
                .map(putResponse -> Pair.of(
                        message.getPayloadWrapper().getMessageService(),
                        message.getPayloadWrapper().getRequestMessageType()));
    }

    /**
     * Message flow is ending, return a message back to calling application.
     *
     * @param context DNP context
     * @param message object payload
     * @return Pair of message service, message type
     */
    private Single<Pair<String, String>> endOfWorkflow(
            DnpContextRx context, SingleMessage<? extends TLObject> message) {
        //TODO TL-3067 Send a message back to the caller when a workflow is done
        context.log().info("Message flow for {} is ENDING!!", message.getMessageProcessingId());
        return Single.just(Pair.of("", ""));
    }
}
