package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.json.JsonAttributes;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.AbstractMap;
import java.util.UUID;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.END_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;

/**
 * Transaction Workflow runtime layer (TWR) Main Handler (directs flow to and from other handlers)
 * Created by jlamendola on 09Nov2022
 */
public class TransactionWorkflowRuntimeMainHandlerV1 implements TLTransactionWorkflowRuntimeHandlerRx
        <SingleMessage<TLJsonObject>> {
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
            DnpContextRx context, SingleMessage<TLJsonObject> message) {
        context.log().debug("TRANSACTION WORKFLOW RUNTIME for {}", message.getMessageProcessingId());
        TLDeciderReturnV2 response = new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        setTransactionIdIfObjectIsPrepopulated(message);
        return Single.just(message.getPayload())
                .flatMap(requestObject -> StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())
                            ? Single.just(requestObject)
                            : getTransactionObject(context, requestObject, message))
                .flatMap(transaction -> handleWorkflowDelegation(context, message, transaction, response))
                .map(tlRequestMessageV2 -> {
                    context.log().debug("Decider message output: {} && {} && {}", tlRequestMessageV2.getMessageType(),
                            tlRequestMessageV2.getMessageService(), response.getActionType());
                    return response.withRequest(tlRequestMessageV2);
                });
    }

    /**
     * Pulls the existing object from S3, if it exists, and merges the values with S3 being the primary source of truth
     * and the request fields being supplementary.
     * If the ID doesn't lead to an object that exists, erase the ID so the transition handler knows to begin properly.
     *
     * @param context DNP Context
     * @param requestObject data sent on request
     * @param message Transaction ID
     * @return full picture for the transaction
     */
    private Single<TLJsonObject> getTransactionObject(
            DnpContextRx context, TLJsonObject requestObject, SingleMessage<TLJsonObject> message) {
        return context.worldview().s3().getModeledObject(
                S3TypeEnum.STATIC, message.getPayloadWrapper().getTransactionObjectId())
                .toSingle(new JsonObject())
                .map(existingObject -> {
                    if (0 == existingObject.size()) {
                        ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper()).setTransactionObjectId(null);
                        return requestObject;
                    } else {
                        context.log().debug("Existing Json object from S3: " + existingObject);
                        context.log().debug("Request json object: " + requestObject);
                        return populateExistingObjectFromRequestFields(context, existingObject, requestObject);
                    }
                });
    }

    /**
     * Takes an existing transaction and populates the data that is different on the request.
     *
     * @param existingObject Saved in S3
     * @param requestObject Sparsely populated request
     * @param context DnpContext
     * @return the full picture for the transaction
     */
    private TLJsonObject populateExistingObjectFromRequestFields(
            DnpContextRx context, JsonObject existingObject, TLJsonObject requestObject) {
        context.log().debug("Updating existing json object: {}, with request object {}", existingObject, requestObject);
        TLJsonObject fullObject = TLJsonObject.of(existingObject.getMap());
        fullObject.put(JsonAttributes.TRANSACTION_DETAILS,
                TLJsonObject.of(
                        existingObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject()).getMap()));
        fullObject.put(JsonAttributes.DATA,
                TLJsonObject.of(existingObject.getJsonObject(JsonAttributes.DATA, new TLJsonObject()).getMap()));

        requestObject.getJsonObject(JsonAttributes.DATA, new TLJsonObject())
                .forEach(attribute -> fullObject.getJsonObject(JsonAttributes.DATA, new TLJsonObject())
                        .put(attribute.getKey(), attribute.getValue()));
        return fullObject;
    }

    /**
     * Determines the next destination for the transaction workflow. Can be to the runtime transition handler,
     * a message for a Base transition post action (BTPA), or the type/service configured for the end
     * of a transaction workflow.
     *
     * @param context             DNP Context
     * @param message             Incoming message
     * @param transaction         workflow object
     * @param response            Response object to update action type accordingly
     * @return Response body that will get sent out. Can be empty
     */
    private Single<TLRequestMessageV2> handleWorkflowDelegation(
            DnpContextRx context, SingleMessage<TLJsonObject> message, TLJsonObject transaction,
            TLDeciderReturnV2 response) {
        //DEFAULT BEHAVIOR: Received Decider response from Runtime Transition Handler or BSTPA.
        // Forward to Runtime Transition Handler to continue the message flow until END_OF_WORKFLOW returns.
        TLRequestMessageV2 deciderMessage = new TLRequestMessageV2()
                .withMessageService(message.getPayloadWrapper().getMessageService())
                .withMessageType(MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE)
                .withPayload(transaction);
        String processStatus = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.PROCESS_STATUS);
        Single<TLRequestMessageV2> modifiedDeciderMessage = Single.just(deciderMessage);
        if (StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())) {
            context.log().debug("TWF Start the workflow for: {}", message.getMessageProcessingId());
            beginTransactionWorkflow(context, message, transaction);
            modifiedDeciderMessage = Single.just(deciderMessage);
        } else if (StringUtils.equals(TransactionProcessStatus.SUCCESS.value(), processStatus)) {
            context.log().debug("TWF ProcessStatus is SUCCESS, processing End TWF");
            modifiedDeciderMessage = endTransactionWorkflow(transaction, context, response, deciderMessage, message);
        } else if (StringUtils.equals(TransactionProcessStatus.PAUSED.value(), processStatus)) {
            //TODO TL-30222 pause transaction workflow
            deciderMessage = new TLRequestMessageV2();
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
            modifiedDeciderMessage = Single.just(deciderMessage);
        } else if (StringUtils.isNotEmpty(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION))) {
            //TODO TL-[number pending] Add CTPA check to if and handling here
            handleBtpaOperations(message, deciderMessage, transaction, context);
            modifiedDeciderMessage = Single.just(deciderMessage);
        } else if (!StringUtils.equals(TransactionProcessStatus.ACTIVE.value(), processStatus)
                && !StringUtils.equals(TransactionProcessStatus.SUBMITTED.value(), processStatus)) {
            //TODO TL-30219 Error handling for invalid responses of some kind
            deciderMessage = new TLRequestMessageV2();
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
            modifiedDeciderMessage = Single.just(deciderMessage);
        }
        return modifiedDeciderMessage;
    }

    /**
     * If BTPA is populated from transition handler response, send the BTPA request.
     * If the BTPA is the one responding, clear the BTPA sent variable from the transaction.
     *
     * @param message        Incoming message
     * @param deciderMessage Outgoing response
     * @param transaction    Current state information
     * @param context        DNP Context
     */
    private void handleBtpaOperations(
            SingleMessage<TLJsonObject> message, TLRequestMessageV2 deciderMessage, TLJsonObject transaction,
            DnpContextRx context) {
        if (StringUtils.equals(MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE,
                message.getPayloadWrapper().getMessageType())) {
            String[] serviceAndType = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION).split("\\|");
            deciderMessage.setMessageService(serviceAndType[0]);
            deciderMessage.setMessageType(serviceAndType[1]);
        } else {
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .remove(JsonAttributes.BASE_TRANSITION_POST_ACTION);
            String objectId = message.getPayloadWrapper().getTransactionObjectId();
            context.worldview().s3().updateModeledObject(S3TypeEnum.STATIC, objectId, transaction);
        }
    }

    /**
     * Initializes some standard header fields.
     *
     * @param context     DNP Context
     * @param message     Message being processed
     * @param transaction workflow object
     */
    private static void beginTransactionWorkflow(
            DnpContextRx context, SingleMessage<TLJsonObject> message, TLJsonObject transaction) {
        String payloadSchemaName = message.getPayloadWrapper().getPayloadSchemaName();
        context.log().debug("TWF Payload schema name: {}", payloadSchemaName);
        //Chop off the ':v1.json' in a safe way
        String[] objectTypeParts = payloadSchemaName.split(":");
        String objectType = objectTypeParts.length >= 2
                ? String.join(":", objectTypeParts[0], objectTypeParts[1])
                : payloadSchemaName;
        transaction.put(JsonAttributes.SCHEMA_ID, objectType);
        transaction.put(JsonAttributes.OBJECT_TYPE, objectType);
        //the version is the number between the "v" and ".json" so chop off the last part and substring the v.
        String[] versionParts = objectTypeParts.length >= 3
                ? objectTypeParts[2].split("\\.")
                : objectTypeParts;
        int version = Integer.parseInt(StringUtils.substring(versionParts[0], 1));
        transaction.put(JsonAttributes.SCHEMA_VERSION, version);
        if (StringUtils.isEmpty(transaction.getString(JsonAttributes.ID))) {
            transaction.put(JsonAttributes.ID, UUID.randomUUID().toString());
        }
        context.log().debug("TWF Object type name: {}", objectType);
    }

    /**
     * If the transaction is being SUBMITTED from a PENDING_START or PAUSED, the transactionObjectId will not be
     * populated from MPF but it will refer to an object that exists so it needs to be populated from the pieces
     * on the header values.
     *
     * @param message request message
     */
    private void setTransactionIdIfObjectIsPrepopulated(SingleMessage<TLJsonObject> message) {
        String guid = message.getPayload().getString(JsonAttributes.ID);
        String objectType = message.getPayload().getString(JsonAttributes.SCHEMA_ID);
        if (StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())
                && StringUtils.isNotEmpty(guid) && StringUtils.isNotEmpty(objectType)) {
            String keyRelative = WorldviewWorkflowHelper.buildTransactionObjectKeyRelative(guid, objectType);
            ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper()).setTransactionObjectId(keyRelative);
        }
    }

    /**
     * Start a transaction from the workflow last state to End state and notify caller
     *
     * @param transaction    workflow object
     * @param context        DNP Context
     * @param response       TLDeciderReturn
     * @param deciderMessage Outgoing response
     * @param message        Message being processed
     * @return Modified TLRequestMessage
     */
    private Single<TLRequestMessageV2> endTransactionWorkflow(
            TLJsonObject transaction, DnpContextRx context, TLDeciderReturnV2 response,
            TLRequestMessageV2 deciderMessage, SingleMessage<TLJsonObject> message) {
        boolean isRequest = ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper())
                .getMessage().getMessageClass().isRequest;
        TransactionProcessStatus requestStatus = TransactionProcessStatus
                .fromValue(message.getPayload().getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getString(JsonAttributes.PROCESS_STATUS));
        TransactionProcessStatus existingStatus = TransactionProcessStatus
                .fromValue(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getString(JsonAttributes.PROCESS_STATUS));
        if (isRequest
                || StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, message.getPayloadWrapper().getMessageType())
                ||  (requestStatus.equals(TransactionProcessStatus.SUCCESS) && !existingStatus.equals(
                        TransactionProcessStatus.SUCCESS))) {
            return processEndTransactionWorkflow(transaction, context, response, deciderMessage, message);
        } else {
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
            String objectId = message.getPayloadWrapper().getTransactionObjectId();
            return context.worldview().s3().updateModeledObject(S3TypeEnum.STATIC, objectId, transaction)
                    .map(putObjectResponse -> {
                        context.log().debug("Transaction moved to End state and object stored with ID: " + objectId);
                        return deciderMessage
                                .withMessageService(message.getPayloadWrapper().getMessageService())
                                .withMessageType(MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE);
                    });
        }
    }

    /**
     * Determines the end transaction workflow message type and service and publishes a fact to the "End" state.
     *
     * @param transaction    Workflow object
     * @param context        DNP Context
     * @param response       TLDeciderReturn
     * @param deciderMessage Response message
     * @param message        request message
     * @return message type and service for next destination
     */
    private Single<TLRequestMessageV2> processEndTransactionWorkflow(
            TLJsonObject transaction, DnpContextRx context, TLDeciderReturnV2 response,
            TLRequestMessageV2 deciderMessage, SingleMessage<TLJsonObject> message) {
        return WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(context, transaction, redisClient, false)
                .map(subWorkflowVersionOwner -> {
                    context.log().info("Retrieved subWorkflow details: " + subWorkflowVersionOwner);
                    // Create and configure the condition object for the workflow transition
                    CommonConditionV1 condition = new CommonConditionV1()
                            .withData(new Data()
                                    .withToState(new WorkflowState().withBaseState(END_STATE))
                                    .withFromState(new WorkflowState()
                                            .withBaseState(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                            .withSubState(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                                    .withObjectType(transaction.getString(JsonAttributes.OBJECT_TYPE))
                                    .withPayloadRef(transaction.toString()))
                            .withAdditionalProperty(ROUTE_OWNER_ID, subWorkflowVersionOwner.getRight());
                    context.log().debug("Configured transition condition: " + condition);
                    return new AbstractMap.SimpleEntry<>(subWorkflowVersionOwner, condition);
                })
                .flatMap(entry -> {
                    context.log().debug("Processing workflow transition for: " + entry.getKey()); // Log processing start
                    return WorldviewWorkflowHelper.getWorkflowData(
                                    context, entry.getKey().getLeft(), entry.getKey().getMiddle(), redisClient)
                            .flatMap(workflowData -> {
                                context.log().debug("Workflow data retrieved: " + workflowData);
                                return WorldviewWorkflowHelper.invokeTransitionMessage(entry.getValue(), context)
                                        .andThen(Single.defer(() -> {
                                            String messageService = getMessageService(message, workflowData);
                                            String messageType = getMessageType(workflowData);
                                            if (StringUtils.equals(
                                                    MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE, messageType)) {
                                                response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
                                            }
                                            // Log the message service and type
                                            context.log().debug("Message Service: {}", messageService);
                                            context.log().debug("Message Type: {}", messageType);
                                            return Single.just(deciderMessage
                                                    .withMessageService(messageService)
                                                    .withMessageType(messageType));
                                        }));
                            });
                })
                .doOnError(error -> {
                    // Log errors to help with debugging and traceability
                    context.log().error("Failed in end transaction workflow: ", error.getMessage());
                });
    }

    private static String getMessageType(WorkflowData workflowData) {
        return StringUtils.isNotEmpty(workflowData.getEndMessageFlowTypeFqn())
                ? workflowData.getEndMessageFlowTypeFqn()
                : MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE;
    }

    private static String getMessageService(SingleMessage<TLJsonObject> message, WorkflowData workflowData) {
        return StringUtils.isNotEmpty(workflowData.getEndMessageFlowService())
                ? workflowData.getEndMessageFlowService()
                : message.getPayloadWrapper().getMessageService();
    }

}
