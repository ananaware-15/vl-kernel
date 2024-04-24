package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.github.jknack.handlebars.internal.lang3.StringUtils;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.parser.Json;

import java.util.Objects;

import io.reactivex.Single;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.END_OF_WORKFLOW;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.getBaseWorkflowData;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.workflowVersionExistsInRedis;

/**
 * Transaction Workflow runtime layer (TWR) Main Handler (directs flow to and from other handlers)
 * Created by jlamendola on 09Nov2022
 */
public class TransactionWorkflowRuntimeMainHandlerV1 implements TLTransactionWorkflowRuntimeHandlerRx
        <SingleMessage<? extends TLObject>> {
    private RedisClient redisClient;

    /**
     * Allows the runtime handler to be initialized with a RedisClient.
     *
     * @param client RedisClient
     * @return itself
     */
    public TransactionWorkflowRuntimeMainHandlerV1 withRedisClient(RedisClient client) {
        this.redisClient = client;
        return this;
    }

    @Override
    public Single<TLDeciderReturnV2> processMessage(
            DnpContextRx context, SingleMessage<? extends TLObject> message) {
        context.log().debug("TRANSACTION WORKFLOW RUNTIME for {}", message.getMessageProcessingId());
        TLMessageFlowState messageFlow = ((PayloadWrapperImpl<?>) message.getPayloadWrapper()).getMessageFlowState();
        boolean startingMessageFlow = Objects.isNull(messageFlow);
        TLDeciderReturnV2 response = new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        return handleMessageFlowDelegation(
                context, message, messageFlow, startingMessageFlow, response)
                .map(tlRequestMessageV2 -> {
                    context.log().debug("Decider message output: {} && {} && {}", tlRequestMessageV2.getMessageType(),
                            tlRequestMessageV2.getMessageService(), response.getActionType());
                    return response.withRequest(tlRequestMessageV2);
                });
    }

    /**
     * Determines the next destination for the message flow. Can be to the runtime transition handler,
     * a message for a Base state transition post action (BSTPA), or the type/service configured for the end
     * of a MessageFlow.
     *
     * @param context             DNP Context
     * @param message             Incoming message
     * @param messageFlow         Message flow status
     * @param startingMessageFlow If the message flow status is blank
     * @param response            Response object to update action type accordingly
     * @return Response body that will get sent out. Can be empty
     */
    private Single<TLRequestMessageV2> handleMessageFlowDelegation(
            DnpContextRx context, SingleMessage<? extends TLObject> message, TLMessageFlowState messageFlow,
            boolean startingMessageFlow, TLDeciderReturnV2 response) {
        //DEFAULT BEHAVIOR: Received Decider response from Runtime Transition Handler or BSTPA.
        // Forward to Runtime Transition Handler to continue the message flow until END_OF_WORKFLOW returns.
        TLRequestMessageV2 deciderMessage = new TLRequestMessageV2()
                .withMessageService(message.getPayloadWrapper().getMessageService())
                .withMessageType(MPF_MESSAGE_FLOW_MESSAGE_TYPE)
                .withPayload(message.getPayload());
        if (startingMessageFlow) {
            context.log().debug("Start the messageFlow for: {}", message.getMessageProcessingId());
            messageFlow = beginMessageFlow(context, message);
            ((PayloadWrapperImpl<?>) message.getPayloadWrapper()).updateMessageFlowState(messageFlow);
        } else if (StringUtils.equals(END_OF_WORKFLOW, messageFlow.getMessageSentForBstpa())) {
            context.log().warn("A decider response has made it into the message flow runtime despite the final"
                    + " state already being reached. This will result in an error.");
            //Reset the request - end of workflow message handler returned to us when they shouldn't.
            //This ends the chain.
            deciderMessage = new TLRequestMessageV2();
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        } else if (StringUtils.isNotEmpty(messageFlow.getMessageSentForBstpa())) {
            handleBstpaOperations(message, deciderMessage, messageFlow);
        }  else if (StringUtils.equals(END_OF_WORKFLOW, messageFlow.getCurrentBaseState())) {
            context.log().debug("Message flow is ending for: {}", messageFlow.getWorkflowObjectType());
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
            messageFlow.setMessageSentForBstpa(END_OF_WORKFLOW);
            ((PayloadWrapperImpl<?>) message.getPayloadWrapper()).updateMessageFlowState(messageFlow);
            return checkEndOfWorkflow(context, messageFlow, deciderMessage);
        }
        return Single.just(deciderMessage);
    }

    /**
     * If BSTPA is populated from transition handler response, send the BSTPA request.
     * If the BSTPA is the one responding, clear the BSTPA sent variable from messageflow.
     *
     * @param message        Incoming message
     * @param deciderMessage Outgoing response
     * @param messageFlow    Current state information
     */
    private void handleBstpaOperations(
            SingleMessage<? extends TLObject> message, TLRequestMessageV2 deciderMessage,
            TLMessageFlowState messageFlow) {
        if (StringUtils.equals(MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE, message.getPayloadWrapper().getMessageType())) {
            String[] serviceAndType = messageFlow.getMessageSentForBstpa().split("\\|");
            deciderMessage.setMessageService(serviceAndType[0]);
            deciderMessage.setMessageType(serviceAndType[1]);
        } else {
            messageFlow.setMessageSentForBstpa(null);
            ((PayloadWrapperImpl<?>) message.getPayloadWrapper()).updateMessageFlowState(messageFlow);
        }
    }

    /**
     * Reads from the global workflow version table, then uses that workflow version
     * to read from the base workflow data table.
     * @param context           context
     * @param messageFlowState  subkey of company id + object type
     * @param deciderMessage    TLRequestMessage To Be Returned
     * @return Single TLRequestMessage
     */
    private Single<TLRequestMessageV2> checkEndOfWorkflow(DnpContextRx context, TLMessageFlowState messageFlowState,
                                                          TLRequestMessageV2 deciderMessage) {
        return workflowVersionExistsInRedis(context, redisClient, messageFlowState.getWorkflowObjectType())
                .flatMap(versionIdOwnerId -> getBaseWorkflowData(context, versionIdOwnerId.getLeft(), redisClient))
                .flatMap(workflowBlob -> Json.decodeValue(workflowBlob, WorkflowData.class).toSingle())
                .flatMap(workflowData -> Single.just(deciderMessage
                        .withMessageService(workflowData.getEndMessageFlowService())
                        .withMessageType(workflowData.getEndMessageFlowTypeFqn())));
    }

    /**
     * Initializes the message flow state.
     *
     * @param context DNP Context
     * @param message Message being processed
     * @return Begin state for messageFlow
     */
    private static TLMessageFlowState beginMessageFlow(DnpContextRx context,
                                                       SingleMessage<? extends TLObject> message) {
        String payloadSchemaName = message.getPayloadWrapper().getPayloadSchemaName();
        context.log().debug("MF Payload schema name: {}", payloadSchemaName);
        //Chop off the ':v1.json' in a safe way
        String[] objectTypeParts = payloadSchemaName.split(":");
        String objectType = objectTypeParts.length >= 2
                ? String.join(":", objectTypeParts[0], objectTypeParts[1])
                : payloadSchemaName;
        context.log().debug("MF Object type name: {}", objectType);
        //This is not a response, but first request to this handler. Initialize Begin state for the MessageFlow.
        return new TLMessageFlowState().withCurrentBaseState(BEGIN_STATE)
                .withWorkflowObjectType(objectType);
    }
}
