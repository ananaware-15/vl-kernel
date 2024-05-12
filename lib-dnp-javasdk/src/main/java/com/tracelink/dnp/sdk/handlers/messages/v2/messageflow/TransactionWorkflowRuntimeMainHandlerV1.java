package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.github.jknack.handlebars.internal.lang3.StringUtils;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.json.JsonAttributes;

import java.util.UUID;

import io.reactivex.Single;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.getBaseWorkflowData;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.workflowVersionExistsInRedis;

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
        if (StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())) {
            context.log().debug("TWF Start the workflow for: {}", message.getMessageProcessingId());
            beginTransactionWorkflow(context, message, transaction);
        } else if (StringUtils.equals(TransactionProcessStatus.SUCCESS.value(), processStatus)) {
            //TODO TL-30217 end transaction workflow
            deciderMessage = new TLRequestMessageV2();
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        } else if (StringUtils.equals(TransactionProcessStatus.PAUSED.value(), processStatus)) {
            //TODO TL-30222 pause transaction workflow
            deciderMessage = new TLRequestMessageV2();
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        } else if (StringUtils.isNotEmpty(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION))) {
            //TODO TL-[number pending] Add CTPA check to if and handling here
            handleBtpaOperations(message, deciderMessage, transaction);
        } else if (!StringUtils.equals(TransactionProcessStatus.ACTIVE.value(), processStatus)
                && !StringUtils.equals(TransactionProcessStatus.SUBMITTED.value(), processStatus)) {
            //TODO TL-30219 Error handling for invalid responses of some kind
            deciderMessage = new TLRequestMessageV2();
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        }
        return Single.just(deciderMessage);
    }

    /**
     * If BTPA is populated from transition handler response, send the BTPA request.
     * If the BTPA is the one responding, clear the BTPA sent variable from the transaction.
     *
     * @param message        Incoming message
     * @param deciderMessage Outgoing response
     * @param transaction    Current state information
     */
    private void handleBtpaOperations(
            SingleMessage<TLJsonObject> message, TLRequestMessageV2 deciderMessage, TLJsonObject transaction) {
        if (StringUtils.equals(MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE,
                message.getPayloadWrapper().getMessageType())) {
            String[] serviceAndType = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION).split("\\|");
            deciderMessage.setMessageService(serviceAndType[0]);
            deciderMessage.setMessageType(serviceAndType[1]);
        } else {
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .remove(JsonAttributes.BASE_TRANSITION_POST_ACTION);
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
    //TODO TL-30217 end transaction workflow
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
}
