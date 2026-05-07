package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.workflow.SubWorkflowData;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.TransitionPostActionStatus;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.workflowmanager.transactionworkflowpausemessagepayloadv1.WorkflowManagerTransactionWorkflowPauseMessagePayloadV1;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.subjects.PublishSubject;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.END_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.NULL_SUB_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.isStatusPaused;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.CURRENT_STATE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TRANSACTION_WORKFLOW_PAUSE_TYPE;

/**
 * Transaction Workflow runtime layer (TWR) Main Handler (directs flow to and from other handlers)
 * Created by jlamendola on 09Nov2022
 */
public class TransactionWorkflowRuntimeMainHandlerV1 implements TLTransactionWorkflowRuntimeHandlerRx
        <SingleMessage<TLJsonObject>> {
    protected static final String BTPA_REPEAT_COUNT = "btpaRepeatCount";
    private static final String MAX_BTPA_PERSIST_CONFIG = "maxBaseStateTransitionPostActionPersistAndRepeatCount";
    private static final Integer DEFAULT_MAX_BTPA_REPEATS = 101;
    public static final String ERROR_MESSAGE = "errorMessage";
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
        String messageProcessingId = message.getMessageProcessingId();
        setTransactionIdIfObjectIsPrepopulated(context, message);
        return Single.just(message.getPayload())
                .flatMap(requestObject -> getTransactionObject(context, requestObject, message))
                .flatMap(transaction ->
                        WorldviewWorkflowHelper.handleIdempotencyCheck(context,
                                        message.getPayloadWrapper().getMessageType(),
                                        messageProcessingId, response, transaction)
                                .flatMap(resp -> {
                                    if (resp.getActionType().equals(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)) {
                                        return Single.just(resp);
                                    }
                                    return handleWorkflowDelegation(context, message, transaction, response)
                                            .map(tlRequestMessageV2 -> {
                                                context.log().debug("Decider message output: {} && {} && {}",
                                                        tlRequestMessageV2.getMessageType(),
                                                        tlRequestMessageV2.getMessageService(),
                                                        response.getActionType());
                                                return response.withRequest(tlRequestMessageV2);
                                            });
                                }));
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
                        S3TypeEnum.STATIC, message.getPayloadWrapper().getTransactionObjectId(),
                        S3Options.builder().withEnableOptimisticLocking(true).build())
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
        JsonObject reqTransactionDetails = requestObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        fullObject.put(JsonAttributes.TRANSACTION_DETAILS,
                TLJsonObject.of(
                        existingObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject()).getMap()));
        if (reqTransactionDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_DURATION)) {
            fullObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .put(JsonAttributes.TRANSACTION_PAUSED_DURATION,
                            reqTransactionDetails.getLong(JsonAttributes.TRANSACTION_PAUSED_DURATION));
        }
        if (reqTransactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_DURATION)) {
            fullObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION,
                            reqTransactionDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION));
        }
        fullObject.put(JsonAttributes.DATA_VERSION, existingObject.getValue(JsonAttributes.DATA_VERSION));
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
        TransactionProcessStatus processStatus = TransactionProcessStatus.fromValue(message.getPayload()
                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS));
        String tpaStatusString = transaction.getJsonObject(JsonAttributes.DATA)
                .getString(JsonAttributes.TRANSITION_POST_ACTION_STATUS);
        TransitionPostActionStatus tpaStatus = StringUtils.isEmpty(tpaStatusString) ? TransitionPostActionStatus.PENDING
                : TransitionPostActionStatus.valueOf(tpaStatusString);
        String messageProcessingId = message.getMessageProcessingId();
        boolean shouldAppend = MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE
                .equals(message.getPayloadWrapper().getMessageType());
        deciderMessage.setMessageOptions(new MessageOptions()
                .withMpfS3TagFile(new MPFS3TagFile()
                        .withS3Key(WorldviewWorkflowHelper.buildKeyRelativeWithUuid(
                                messageProcessingId, transaction.getString(JsonAttributes.ID), shouldAppend))
                        .withS3TypeEnum(S3TypeEnum.STATIC)
                        .withShouldAppendTag(Boolean.TRUE)));
        if (StringUtils.isEmpty(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.MESSAGE_SERVICE))) {
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .put(JsonAttributes.MESSAGE_SERVICE, message.getPayloadWrapper().getMessageService());
        }
        if (!TransactionProcessStatus.RETRYING.equals(processStatus)
                && !TransactionProcessStatus.ERROR.equals(processStatus)) {
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .remove(MPFErrorHandlingUtil.ERROR_MESSAGE);
        }
        if (StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())) {
            context.log().debug("TWF Start the workflow for: {}", message.getMessageProcessingId());
            beginTransactionWorkflow(context, message, transaction);
            return Single.just(deciderMessage);
        } else if (TransactionProcessStatus.ERROR.equals(processStatus)) {
            return errorTransactionWorkflow(context, transaction, response, message);
        } else if (TransactionProcessStatus.DONE.equals(processStatus)) {
            context.log().debug("TWF ProcessStatus is DONE, processing End TWF");
            return endTransactionWorkflow(transaction, context, response, deciderMessage, message, false);
        } else if (TransactionProcessStatus.PAUSED.equals(processStatus)
                || TransactionProcessStatus.PAUSED_WTH_ERROR.equals(processStatus)) {
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
            return pauseTransactionWorkflow(context, transaction, processStatus, message);
        } else if (checkIfExecuteBtpaCtpa(transaction, tpaStatus)) {
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .remove(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID);
            TLRequestMessageV2 finalDeciderMessage = deciderMessage;
            return handleBtpaOperations(
                    message, response, deciderMessage, transaction, context, processStatus, tpaStatus)
                    .flatMap(deciderMessageResponse ->
                            handleCtpaOperations(message, deciderMessageResponse, transaction, context, response))
                    .onErrorResumeNext(err ->
                            (err instanceof NonRetryableException)
                                    ? handleErrorTPA(context, transaction, finalDeciderMessage, err)
                                    : Single.error(err)
                    );
        } else if (!TransactionProcessStatus.ACTIVE.equals(processStatus)
                && !TransactionProcessStatus.SUBMITTED.equals(processStatus)) {
            //TODO TL-30219 Error handling for invalid responses of some kind
            deciderMessage = new TLRequestMessageV2();
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
            return Single.just(deciderMessage);
        } else {
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .remove(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID);
            return Single.just(deciderMessage);
        }
    }

    /**
     * Checks if either the BTPA or the CTPA is present in the
     * transaction object and ensures that the tpaStatus is not
     * equal to BTPA_AND_CTPA_COMPLETED.
     *
     * @param transaction transaction Object
     * @param tpaStatus tpaStatus
     * @return true if (BTPA or CTPA is present) and tpaStatus is not BTPA_AND_CTPA_COMPLETED; else false
     */
    private boolean checkIfExecuteBtpaCtpa(TLJsonObject transaction, TransitionPostActionStatus tpaStatus) {
        return (StringUtils.isNotEmpty(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION))
                || StringUtils.isNotEmpty(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)))
                && !tpaStatus.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED);
    }

    /**
     * If BTPA is populated from transition handler response, send the BTPA request.
     * If the BTPA is the one responding, clear the BTPA sent variable from the transaction.
     *
     * @param message        Incoming message
     * @param response       Decider response object to set context variables on (if applicable)
     * @param deciderMessage Outgoing response
     * @param transaction    Current state information
     * @param context        DNP Context
     * @param processStatus  Process status on the request
     * @param tpaStatus      Transaction Post Action status from request
     * @return TLRequestMessageV2
     */
    protected Single<TLRequestMessageV2> handleBtpaOperations(
            SingleMessage<TLJsonObject> message, TLDeciderReturnV2 response, TLRequestMessageV2 deciderMessage,
            TLJsonObject transaction, DnpContextRx context, TransactionProcessStatus processStatus,
            TransitionPostActionStatus tpaStatus) {
        if (StringUtils.isNotEmpty(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION))
                && WorldviewWorkflowHelper.isBtpaOperationStatus(tpaStatus)) {
            if (StringUtils.equals(MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE,
                    message.getPayloadWrapper().getMessageType())
                    || shouldReprocessBtpa(processStatus, tpaStatus)
                    || TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.equals(tpaStatus)) {
                return prepareRequestToBtpa(message, response, deciderMessage, transaction, context, tpaStatus);
            } else {
                transaction.getJsonObject(JsonAttributes.DATA).put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                        TransitionPostActionStatus.BTPA_COMPLETED.value());
                String objectId = message.getPayloadWrapper().getTransactionObjectId();
                context.log().debug("Writing transaction workflow to "
                        + objectId + " btpa with transaction: " + transaction);
                return saveTransactionToS3(context, message, transaction, objectId, deciderMessage);
            }
        } else {
            return Single.just(deciderMessage);
        }
    }

    /**
     * Sets the messageType and service on decider response to call a BTPA. If there's a persist and repeat involved,
     * TWR will save to S3 first unless it's exceeded the maximum number of repeats.
     *
     * @param message        Request/Response message to TWR
     * @param response       Outgoing decider response
     * @param deciderMessage Repsonse payload information
     * @param transaction    Transaction object payload
     * @param context        DNP Context
     * @param tpaStatus      post-action status of transaction
     * @return Populated outgoing response payload
     */
    private Single<TLRequestMessageV2> prepareRequestToBtpa(
            SingleMessage<TLJsonObject> message, TLDeciderReturnV2 response, TLRequestMessageV2 deciderMessage,
            TLJsonObject transaction, DnpContextRx context, TransitionPostActionStatus tpaStatus) {
        TLJsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        String currentStatus = transactionDetails.getString(JsonAttributes.PROCESS_STATUS);
        if (!(TransactionProcessStatus.ACTIVE.value().equals(currentStatus))
                && transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)) {
            transactionDetails.put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME,
                    Instant.now().toEpochMilli());
        }
        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        String[] serviceAndType = transactionDetails.getString(JsonAttributes.BASE_TRANSITION_POST_ACTION).split("\\|");
        deciderMessage.setMessageService(serviceAndType[0]);
        deciderMessage.setMessageType(serviceAndType[1]);
        if (TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.equals(tpaStatus)) {
            int repeatCount = Integer.parseInt(message.getContextVariables()
                    .getOrDefault(BTPA_REPEAT_COUNT, "0"));
            response.setContextVariables(Map.of(BTPA_REPEAT_COUNT, Integer.toString(++repeatCount)));
            String objectId = message.getPayloadWrapper().getTransactionObjectId();
            if (repeatCount > context.configuration()
                    .getValue(MAX_BTPA_PERSIST_CONFIG, DEFAULT_MAX_BTPA_REPEATS, Integer.class)) {
                return Single.error(new BadRequestException(
                        "Maximum number of BTPA repeats exceeded, terminating transaction workflow for "
                                + "transaction: " + objectId));
            }
            return saveTransactionToS3(context, message, transaction, objectId, deciderMessage);
        }
        return Single.just(deciderMessage);
    }

    /**
     * Saves a transaction to S3 after being operated one, and also indexes in ElasticSearch.
     *
     * @param context        DNP Context
     * @param message        mpf message object
     * @param transaction    Object to save
     * @param objectId       ID to save it to
     * @param deciderMessage Return value to pass through
     * @return decider message for the MPF handler
     */
    private Single<TLRequestMessageV2> saveTransactionToS3(
            DnpContextRx context, SingleMessage<TLJsonObject> message, TLJsonObject transaction,
            String objectId, TLRequestMessageV2 deciderMessage) {

        return context.worldview().tls3().upsert(
                        S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, objectId, transaction,
                        S3Options.builder().withEnableOptimisticLocking(true).build())
                .onErrorResumeNext(err -> {
                    if (err instanceof Try.NonFatalException) {
                        context.log().warn("Try.NonFatalException in BTPA transaction "
                                        + "- BSTPA returned invalid data while updating transaction into S3: {}",
                                err.getMessage());
                        return Single.error(new ValidationException(
                                "BSTPA schema validation failed : " + err.getMessage()));
                    }
                    if (err instanceof OptimisticLockingException) {
                        context.log().warn(
                                "Found the optimisticLockingException while updating transaction object.");
                        return WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(
                                context, transaction, objectId);
                    }
                    return Single.error(err);
                })
                .map(esResponse -> deciderMessage);
    }


    /**
     * Checks if a message to TWR is replaying a BTPA from paused.
     *
     * @param processStatus Process status on the request
     * @param tpaStatus     Transaction Post Action status from requests
     * @return true if the process status is SUBMITTED and tpaStatus is PENDING
     */
    private boolean shouldReprocessBtpa(TransactionProcessStatus processStatus, TransitionPostActionStatus tpaStatus) {
        return processStatus.equals(TransactionProcessStatus.SUBMITTED)
                && tpaStatus.equals(TransitionPostActionStatus.PENDING);
    }

    /**
     * If CTPA is populated from transition handler response, send the CTPA request.
     *
     * @param message        Incoming message
     * @param deciderMessage Outgoing response
     * @param transaction    Current state information
     * @param context        DNP Context
     * @param response       TWR decider response
     * @return TLRequestMessage
     */
    protected Single<TLRequestMessageV2> handleCtpaOperations(
            SingleMessage<TLJsonObject> message, TLRequestMessageV2 deciderMessage,
            TLJsonObject transaction, DnpContextRx context, TLDeciderReturnV2 response) {
        if (checkIfCtpaIsNotEmptyAndBtpaIsCompleted(transaction)) {
            String subWorkflowObjectType = WorldviewWorkflowHelper.getObjectTypeFromJson(context, transaction);
            String ctpa = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION);
            String ctpaFromStates = ctpa.split(":")[0];
            String ctpaToStates = ctpa.split(":")[1];
            String[] fromStateArray = ctpaFromStates.split(",");
            String fromBaseState = fromStateArray[0];
            String fromSubState = StringUtils.equals(NULL_SUB_STATE, fromStateArray[1]) ? null : fromStateArray[1];
            String[] toStateArray = ctpaToStates.split(",");
            String toBaseState = toStateArray[0];
            String toSubState = StringUtils.equals(NULL_SUB_STATE, toStateArray[1]) ? null : toStateArray[1];
            return getWorkflowData(context, transaction)
                    .flatMap(workflowData -> getCustomTransitionActionSnippet(
                            context, workflowData, subWorkflowObjectType, fromBaseState,
                            fromSubState, toBaseState, toSubState)
                            .flatMap(ctpaList -> {
                                if (ctpaList.isEmpty()) {
                                    return updateTpaStatusInS3(
                                            context, transaction, message, true)
                                            .map(ign -> deciderMessage);
                                } else {
                                    return executeCtpaList(message, deciderMessage,
                                            transaction, context, ctpaList, response);
                                }
                            }));
        } else {
            return updateTpaStatusInS3(context, transaction, message, true)
                    .map(ign -> deciderMessage);
        }
    }

    /**
     * Takes a list of javascript code snippets from a custom transition and executes them one at a time,
     * saving the changes to the transaction after each individual snippet.
     *
     * @param message        Incoming message
     * @param deciderMessage Outgoing response
     * @param transaction    Current state information
     * @param context        DNP Context
     * @param ctpaList       Post-transition action snippets
     * @param response       TWR decider response
     * @return Response to MPF
     */
    protected Single<TLRequestMessageV2> executeCtpaList(
            SingleMessage<TLJsonObject> message, TLRequestMessageV2 deciderMessage, TLJsonObject transaction,
            DnpContextRx context, List<SubWorkflowData.CodeSnippit> ctpaList, TLDeciderReturnV2 response) {
        PublishSubject<Boolean> stopSignal = PublishSubject.create();
        context.log().debug("Executing list of CTPAs of length: " + ctpaList.size());
        return Observable.fromIterable(ctpaList)
                .concatMapSingle(snippet -> executePostActionSnippet(context, transaction, snippet)
                        .flatMap(updatedTransaction -> {
                            context.log().debug("CTPA PAUSE: Updated transaction back from the CTPA: "
                                    + updatedTransaction.toString());
                            transaction.getMap().clear();
                            transaction.getMap().putAll(updatedTransaction.getMap());
                            if (checkForPauseCTPAResponse(updatedTransaction)) {
                                context.log().debug("Transaction "
                                        + transaction.getString(JsonAttributes.ID)
                                        + " was PAUSED as a result of the CTPA");
                                stopSignal.onNext(true);
                                return Single.just(updatedTransaction);
                            } else if (isCtpaStatusDone(transaction)) {
                                context.log().debug("CPTA set TWF ProcessStatus to DONE, skipping other snippets");
                                stopSignal.onNext(true);
                                return Single.just(transaction);
                            } else {
                                return updateTpaStatusInS3(context, transaction, message, false);
                            }
                        }).onErrorResumeNext(err -> {
                            stopSignal.onError(err);
                            return Single.error(err);
                        }))
                .takeUntil(stopSignal)
                .defaultIfEmpty(transaction)
                .lastOrError()
                .flatMap(updatedTransaction -> {
                    TransactionProcessStatus processStatus = TransactionProcessStatus.fromValue(updatedTransaction
                            .getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                            .getString(JsonAttributes.PROCESS_STATUS));
                    if (isStatusPaused(processStatus)) {
                        response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
                        return pauseTransactionWorkflow(context,
                                        transaction,
                                        processStatus,
                                        message);
                    } else if (isCtpaStatusDone(updatedTransaction)) {
                        context.log().debug("CPTA set TWF ProcessStatus to DONE, processing End TWF");
                        transaction.getJsonObject(JsonAttributes.DATA)
                                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                        TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value());
                        return endTransactionWorkflow(transaction, context, response, deciderMessage, message, true);
                    } else {
                        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                .remove(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID);
                        return updateTpaStatusInS3(context, transaction, message, true)
                                .map(ign -> deciderMessage);
                    }
                })
                .onErrorResumeNext(err -> {
                    if (err instanceof NonRetryableException) {
                        return handleErrorTPA(context, transaction, deciderMessage, err);
                    }
                    return Single.error(err);
                });
    }

    /**
     * Checks the updated transaction for a paused status.
     *
     * @param updatedTransaction Transaction json object returned from a completed CTPA.
     * @return true if the transaction now has a process status of PAUSED. False otherwise.
     */
    private boolean checkForPauseCTPAResponse(TLJsonObject updatedTransaction) {
        String processStatus = updatedTransaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.PROCESS_STATUS);
        return StringUtils.equals(processStatus, TransactionProcessStatus.PAUSED.value());
    }

    /**
     * Checks the updated transaction for a DONE status.
     *
     * @param updatedTransaction Transaction json object returned from a completed CTPA.
     * @return true if the transaction now has a process status of PAUSED. False otherwise.
     */
    private boolean isCtpaStatusDone(TLJsonObject updatedTransaction) {
        String processStatus = updatedTransaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.PROCESS_STATUS);
        return StringUtils.equals(processStatus, TransactionProcessStatus.DONE.value());
    }

    /**
     * Checks if the CTPA is empty and verifies if the BTPA
     * status is marked as completed.
     *
     * @param transaction transaction Object
     * @return true if CTPA is empty and BTPA status is marked as BTPA_COMPLETED; else false
     */
    private boolean checkIfCtpaIsNotEmptyAndBtpaIsCompleted(TLJsonObject transaction) {
        return StringUtils.isNotEmpty(transaction.getJsonObject(
                JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION))
                && StringUtils.equals(transaction.getJsonObject(JsonAttributes.DATA)
                .getString(JsonAttributes.TRANSITION_POST_ACTION_STATUS),
                TransitionPostActionStatus.BTPA_COMPLETED.value());
    }

    /**
     * Gets the workflow data
     *
     * @param context Dnp context
     * @param transaction transaction Object
     * @return workflow Data
     */
    private Single<WorkflowData> getWorkflowData(DnpContextRx context, TLJsonObject transaction) {
        return WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(context, transaction, redisClient, false)
                .flatMap(subWorkflowVersionOwner -> WorldviewWorkflowHelper.getWorkflowData(
                        context, subWorkflowVersionOwner.getLeft(), subWorkflowVersionOwner.getMiddle(), redisClient));
    }

    /**
     * Fetches the post action snippets
     *
     * @param context context
     * @param workflowData transaction Object
     * @param subWorkflowObjectType subWorkflowObjectType
     * @return true if CTPA is empty and BTPA status is marked as BTPA_COMPLETED; else false
     */
    private Single<List<SubWorkflowData.CodeSnippit>> getCustomTransitionActionSnippet(
            DnpContextRx context, WorkflowData workflowData, String subWorkflowObjectType,
            String fromBaseState, String fromSubState, String toBaseState, String toSubState) {
        return WorldviewWorkflowHelper.getTransitionJavascriptSnippet(
                context, new CommonConditionV1(), subWorkflowObjectType, workflowData,
                new WorkflowState().withBaseState(fromBaseState).withSubState(fromSubState),
                new WorkflowState().withBaseState(toBaseState).withSubState(toSubState));
    }

    /**
     * Executes the Post Action Snippet
     *
     * @param context context
     * @param transaction Transaction Object
     * @param snippet SubWorkflow Data Custom Action Snippet
     * @return Updated Transaction Object
     */
    private Single<TLJsonObject> executePostActionSnippet(
            DnpContextRx context, TLJsonObject transaction, SubWorkflowData.CodeSnippit snippet) {
        return WorldviewWorkflowHelper.executeCustomTransitionPostAction(context, transaction, snippet)
                .flatMap(updatedTransaction -> {
                    if (WorldviewWorkflowHelper.isTransactionWorkflowHeaderChangeInvalid(
                            updatedTransaction, transaction, S3ClientOwner.TRACELINK_TWF)) {
                        return Single.error(new ValidationException(
                                "CTPA Cannot update header fields on transaction object except 'processStatus' to "
                                        + "PAUSED, PAUSED_WITH_ERROR, or DONE"));
                    }
                    return Single.just(updatedTransaction);
                });
    }

    /**
     * Updates the TPA status in S3.
     *
     * @param context        DnpContext
     * @param transaction    Transaction Object
     * @param message        message
     * @param finalCtpaSave  true if the tpaStatus should be updated to fully complete
     * @return TLRequestMessageV2
     */
    private Single<TLJsonObject> updateTpaStatusInS3(
            DnpContextRx context, TLJsonObject transaction,
            SingleMessage<TLJsonObject> message, boolean finalCtpaSave) {
        if (StringUtils.equals(transaction.getJsonObject(JsonAttributes.DATA)
                        .getString(JsonAttributes.TRANSITION_POST_ACTION_STATUS),
                TransitionPostActionStatus.BTPA_COMPLETED.value())) {
            if (finalCtpaSave) {
                transaction.getJsonObject(JsonAttributes.DATA).put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                        TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value());
            }
            String objectId = message.getPayloadWrapper().getTransactionObjectId();
            return context.worldview().tls3().upsert(
                            S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, objectId, transaction,
                            S3Options.builder().withEnableOptimisticLocking(true).build())
                    .onErrorResumeNext(err -> {
                        if (err instanceof OptimisticLockingException) {
                            context.log().warn(
                                    "Found the optimisticLockingException while updating transaction object.");
                            return WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(
                                    context, transaction, objectId);
                        }
                        return Single.error(err);
                    })
                    .flatMap(esResponse -> Single.just(transaction));
        } else {
            return Single.just(transaction);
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
        Pair<String, String[]> objectTypeParse = extractObjectTypeFromPayloadSchemaName(
                context, message.getPayloadWrapper().getPayloadSchemaName());
        transaction.put(JsonAttributes.SCHEMA_ID, objectTypeParse.getLeft());
        transaction.put(JsonAttributes.OBJECT_TYPE, objectTypeParse.getLeft());
        //the version is the number between the "v" and ".json" so chop off the last part and substring the v.
        String[] versionParts = objectTypeParse.getRight().length >= 3
                ? objectTypeParse.getRight()[2].split("\\.")
                : objectTypeParse.getRight();
        int version = Integer.parseInt(StringUtils.substring(versionParts[0], 1));
        transaction.put(JsonAttributes.SCHEMA_VERSION, version);
        if (StringUtils.isEmpty(transaction.getString(JsonAttributes.ID))) {
            String id = WorldviewWorkflowHelper.generateTransactionS3Id(objectTypeParse.getLeft());
            transaction.put(JsonAttributes.ID, id);
        }
        context.log().debug("TWF Object type name: {}", objectTypeParse.getLeft());
    }

    /**
     * Gets the object type from message type payload schema name.
     *
     * @param context DNP Context
     * @param payloadSchemaName Name to derive from
     * @return Pair of object type and the parts just in case
     */
    private static Pair<String, String[]> extractObjectTypeFromPayloadSchemaName(
            DnpContextRx context, String payloadSchemaName) {
        context.log().debug("TWF Payload schema name: {}", payloadSchemaName);
        //Chop off the ':v1.json' in a safe way
        String[] objectTypeParts = payloadSchemaName.split(":");
        String objectType = objectTypeParts.length >= 2
                ? String.join(":", objectTypeParts[0], objectTypeParts[1])
                : payloadSchemaName;
        return Pair.of(objectType, objectTypeParts);
    }

    /**
     * If the transaction is being SUBMITTED from a PENDING_START or PAUSED, the transactionObjectId will not be
     * populated from MPF but it will refer to an object that exists so it needs to be populated from the pieces
     * on the header values.
     *
     * @param message request message
     */
    private void setTransactionIdIfObjectIsPrepopulated(DnpContextRx context, SingleMessage<TLJsonObject> message) {
        String objectType = message.getPayload().getString(JsonAttributes.SCHEMA_ID);
        if (StringUtils.isEmpty(objectType)) {
            objectType = extractObjectTypeFromPayloadSchemaName(
                    context, message.getPayloadWrapper().getPayloadSchemaName()).getLeft();
        }
        String id = StringUtils.isNotEmpty(message.getPayload().getString(JsonAttributes.ID))
                ? message.getPayload().getString(JsonAttributes.ID)
                : WorldviewWorkflowHelper.generateTransactionS3Id(objectType);
        if (StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())
                && StringUtils.isNotEmpty(id)
                && StringUtils.isNotEmpty(objectType)) {
            id = WorldviewWorkflowHelper.convertGuidToS3Identifier(id, objectType);
            message.getPayload().put(JsonAttributes.ID, id);
            String keyRelative = WorldviewWorkflowHelper.getKeyRelativeFromTransaction(id);
            ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper()).setTransactionObjectId(keyRelative);
        }
    }

    /**
     * Save the transaction payload into S3 and ES from errorMessageHandler response
     *
     * @param transaction    workflow object
     * @param context        DNP Context
     * @param response       TLDeciderReturn
     * @param message        Message being processed
     * @return Modified TLRequestMessage
     */
    protected Single<TLRequestMessageV2> errorTransactionWorkflow(
            DnpContextRx context, TLJsonObject transaction, TLDeciderReturnV2 response,
            SingleMessage<TLJsonObject> message) {
        context.log().debug("Returning from Error message handler and updating the transaction " + transaction);
        response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        JsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        String currentProcessStaus = transactionDetails.getString(JsonAttributes.PROCESS_STATUS);
        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR);
        String errMessage = message.getPayload()
                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(ERROR_MESSAGE);
        transactionDetails.put(ERROR_MESSAGE, errMessage);
        transactionDetails.put(JsonAttributes.IS_RESPONSE_SENT, Boolean.TRUE);
        if (transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)
                && currentProcessStaus.equals(TransactionProcessStatus.ACTIVE.value())) {
            transactionDetails.put(
                    JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli());
            transaction.put(JsonAttributes.TRANSACTION_DETAILS,
                    WorldviewWorkflowHelper.calculateTransactionProcessingTime(
                            transactionDetails, transaction.getLong(JsonAttributes.LAST_UPDATE_DATE)));
        }
        String keyRelative = message.getPayloadWrapper().getTransactionObjectId();
        return context.worldview().tls3().upsert(
                        S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, keyRelative, transaction,
                        S3Options.builder().withEnableOptimisticLocking(true).build())
                .onErrorResumeNext(err -> {
                    if (err instanceof OptimisticLockingException) {
                        context.log().warn("Found the optimisticLockingException while updating transaction "
                                + "object for errorTransaction.");
                        return WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(
                                context, transaction, keyRelative);
                    }
                    if (err instanceof Try.NonFatalException) {
                        context.log().warn("Try.NonFatalException in errorTransactionWorkflow "
                                        + "- Error BSTPA returned invalid data while updating transaction into S3: {}",
                                err.getMessage());
                        return Single.error(new ValidationException(
                                "Error BSTPA validation failed: " + err.getMessage()));
                    }
                    return Single.error(err);
                })
                .flatMap(writeResult -> {
                    ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper())
                            .setTransactionObjectId(null);
                    String errorMessage = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                            .getString(ERROR_MESSAGE);
                    return Single.error(new InternalServerErrorException(errorMessage));
                });
    }

    /**
     * Start a transaction from the workflow last state to End state and notify caller
     *
     * @param transaction    workflow object
     * @param context        DNP Context
     * @param response       TLDeciderReturn
     * @param deciderMessage Outgoing response
     * @param message        Message being processed
     * @param fromCtpa       Skips most end transaction workflow validation if we know it's from a CTPA
     * @return Modified TLRequestMessage
     */
    protected Single<TLRequestMessageV2> endTransactionWorkflow(
            TLJsonObject transaction, DnpContextRx context, TLDeciderReturnV2 response,
            TLRequestMessageV2 deciderMessage, SingleMessage<TLJsonObject> message, boolean fromCtpa) {
        boolean isRequest = ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper())
                .getMessage().getMessageClass().isRequest;
        TransactionProcessStatus requestStatus = TransactionProcessStatus
                .fromValue(message.getPayload().getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getString(JsonAttributes.PROCESS_STATUS));
        TransactionProcessStatus existingStatus = TransactionProcessStatus
                .fromValue(transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getString(JsonAttributes.PROCESS_STATUS));
        if (isRequest || fromCtpa
                || StringUtils.isNotEmpty(message.getPayload().getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID))
                || StringUtils.equals(
                MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, message.getPayloadWrapper().getMessageType())
                || (requestStatus.equals(TransactionProcessStatus.DONE) && !existingStatus.equals(
                TransactionProcessStatus.DONE))) {
            context.log().debug("Transaction marked as 'DONE'. Transition to implicit 'Done' state...");
            return processEndTransactionWorkflow(transaction, context, response, deciderMessage, message);
        } else {
            context.log().debug("Returning from 'End' handler defined for transaction, sending response...");
            response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
            String objectId = message.getPayloadWrapper().getTransactionObjectId();
            JsonObject elasticSearchJson = WorldviewWorkflowHelper.getElasticSearchJson(context, transaction);
            context.log().debug("Writing transaction workflow to "
                    + objectId + " ending with transaction: " + transaction);
            if (transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 0L) > 0) {
                transaction.put(JsonAttributes.TRANSACTION_DETAILS, WorldviewWorkflowHelper
                        .calculateTransactionProcessingTime(
                                transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS),
                                transaction.getLong(JsonAttributes.LAST_UPDATE_DATE)));
            }
            if (transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .containsKey(JsonAttributes.IS_RESPONSE_SENT)) {
                transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .put(JsonAttributes.IS_RESPONSE_SENT, Boolean.TRUE);
            }
            return context.worldview().tls3().upsert(
                            S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, objectId, transaction,
                            S3Options.builder().withEnableOptimisticLocking(true).build())
                    .onErrorResumeNext(err -> {
                        if (err instanceof OptimisticLockingException) {
                            context.log().warn(
                                    "Found the optimisticLockingException while updating transaction object.");
                            return WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(
                                    context, transaction, objectId);
                        }
                        return Single.error(err);
                    })
                    .flatMap(putObjectResponse -> {
                        context.log().debug("Transaction moved to End state and object stored with ID: "
                                + objectId);
                        publishTWRMetrics(context, transaction);
                        return getWorkflowData(context, transaction)
                                .map(workflowData -> {
                                    String doneMessageType = workflowData.getDoneMessageFlowTypeFqn();
                                    if (StringUtils.isNotEmpty(doneMessageType)) {
                                        return deciderMessage
                                                .withMessageType(doneMessageType)
                                                .withMessageService(message.getPayloadWrapper().getMessageService());
                                    } else {
                                        return deciderMessage
                                                .withMessageService(message.getPayloadWrapper().getMessageService())
                                                .withMessageType(MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE);
                                    }
                                });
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
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.DONE.value());
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .remove(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID);
        return WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(context, transaction, redisClient, false)
                .flatMap(subWorkflowVersionOwner -> {
                    context.log().debug("Retrieved subWorkflow details: " + subWorkflowVersionOwner);
                    return directEndOfWorkflowMessages(
                            context, response, deciderMessage, message, transaction, subWorkflowVersionOwner);
                })
                .doOnError(error -> {
                    context.log().error("Failed in end transaction workflow: ", error.getMessage());
                });
    }

    /**
     * Sends transition message to WM, and if an end workflow handler is configured, direct the next message
     * to go there otherwise return to the original caller.
     *
     * @param context                    DNP Context
     * @param response                   Response to augment
     * @param deciderMessage             Message type and service
     * @param message                    Request message
     * @param transaction                Transaction data
     * @param subWorkflowVersionAndOwner workflow data
     * @return TLRequestMessage to direct next TWR action
     */
    private Single<TLRequestMessageV2> directEndOfWorkflowMessages(
            DnpContextRx context, TLDeciderReturnV2 response, TLRequestMessageV2 deciderMessage,
            SingleMessage<TLJsonObject> message, TLJsonObject transaction,
            Triple<String, String, String> subWorkflowVersionAndOwner) {
        context.log().debug("Processing workflow transition for: " + subWorkflowVersionAndOwner);
        return WorldviewWorkflowHelper.getWorkflowData(context, subWorkflowVersionAndOwner.getLeft(),
                        subWorkflowVersionAndOwner.getMiddle(), redisClient)
                .flatMap(workflowData -> {
                    context.log().debug("Workflow data retrieved: " + workflowData);
                    CommonConditionV1 workflowStateInfo = getTransitionMessageInfo(
                            transaction, context, subWorkflowVersionAndOwner.getRight());
                    return WorldviewWorkflowHelper.invokeTransitionMessage(workflowStateInfo, context)
                            .andThen(Single.defer(() -> {
                                String messageService = getEndMessageService(message, workflowData);
                                String messageType = getEndOrDoneMessageType(workflowData);
                                if (StringUtils.equals(MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE, messageType)
                                        || StringUtils.equals(messageType, workflowData.getDoneMessageFlowTypeFqn())) {
                                    response.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

                                    JsonObject transactionDetails = transaction.getJsonObject(
                                            JsonAttributes.TRANSACTION_DETAILS);
                                    if (transactionDetails.containsKey(
                                            JsonAttributes.TRANSACTION_PROCESSING_START_TIME)) {
                                        transaction.put(JsonAttributes.TRANSACTION_DETAILS,
                                                WorldviewWorkflowHelper.calculateTransactionProcessingTime(
                                                        transactionDetails,
                                                        transaction.getLong(JsonAttributes.LAST_UPDATE_DATE)));
                                    }
                                    if (transactionDetails.containsKey(JsonAttributes.IS_RESPONSE_SENT)) {
                                        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(
                                                JsonAttributes.IS_RESPONSE_SENT, Boolean.TRUE);
                                    }
                                    publishTWRMetrics(context, transaction);
                                }
                                context.log().debug("Message Service: {}", messageService);
                                context.log().debug("Message Type: {}", messageType);
                                JsonObject elasticSearchJson = WorldviewWorkflowHelper.getElasticSearchJson(context,
                                        transaction);
                                String keyRelative = message.getPayloadWrapper().getTransactionObjectId();
                                context.log().debug("Writing transaction workflow to "
                                        + keyRelative
                                        + " direct ending with transaction: " + transaction);
                                return context.worldview().tls3().upsert(
                                                S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, keyRelative, transaction,
                                                S3Options.builder().withEnableOptimisticLocking(true).build())
                                        .onErrorResumeNext(err -> {
                                            if (err instanceof OptimisticLockingException) {
                                                context.log().warn("Found the optimisticLockingException while "
                                                        + "updating transaction object.");
                                                return WorldviewWorkflowHelper
                                                        .updateTransactionInS3WithUpdatedDataVersion(
                                                                context, transaction,
                                                                keyRelative);
                                            }
                                            return Single.error(err);
                                        })
                                        .map(objectResponse -> deciderMessage
                                                .withMessageService(messageService).withMessageType(messageType));
                            }));
                });
    }

    /**
     * Fetches the information used to invoke a transition message.
     *
     * @param transaction   Object data
     * @param context       DNP context
     * @param workflowOwner owner used to retrieve workflow
     * @return Object used in transition message processing
     */
    private static CommonConditionV1 getTransitionMessageInfo(
            TLJsonObject transaction, DnpContextRx context, String workflowOwner) {
        CommonConditionV1 condition = new CommonConditionV1()
                .withData(new Data()
                        .withToState(new WorkflowState().withBaseState(END_STATE))
                        .withFromState(new WorkflowState()
                                .withBaseState(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                        .withObjectType(transaction.getString(JsonAttributes.OBJECT_TYPE))
                        .withPayloadRef(transaction.toString()))
                .withAdditionalProperty(ROUTE_OWNER_ID, workflowOwner);
        context.log().debug("Configured transition condition: " + condition);
        return condition;
    }

    /**
     * Determines the appropriate message type to be used for publishing
     * workflow end or done events.
     *
     * @param workflowData The workflow context and execution data used to determine the end or done message type.
     *
     * @return The message type to be used for workflow end or done events.
     */
    private static String getEndOrDoneMessageType(WorkflowData workflowData) {
        return StringUtils.isNotEmpty(workflowData.getEndMessageFlowTypeFqn())
                ? workflowData.getEndMessageFlowTypeFqn()
                : (StringUtils.isNotEmpty(workflowData.getDoneMessageFlowTypeFqn())
                ? workflowData.getDoneMessageFlowTypeFqn()
                : MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE);
    }

    /**
     * Determines the appropriate message service to be used for publishing
     * workflow end or completion messages.
     *
     * @param message The incoming workflow message containing metadata used to resolve the end message service.
     *
     * @param workflowData The workflow context and execution data used to determine where end messages should
     *                     be routed.
     *
     * @return The name of the message service for publishing workflow end messages.
     */
    private static String getEndMessageService(SingleMessage<TLJsonObject> message, WorkflowData workflowData) {
        return StringUtils.isNotEmpty(workflowData.getEndMessageFlowService())
                ? workflowData.getEndMessageFlowService()
                : message.getPayloadWrapper().getMessageService();
    }

    /**
     * Pause transaction in S3.
     *
     * @param context                DNP Context
     * @param transaction            Current state information
     * @param processStatus          Transaction process status
     * @param message                Incoming message
     */
    private Single<TLRequestMessageV2> pauseTransactionWorkflow(DnpContextRx context, TLJsonObject transaction,
                                                                TransactionProcessStatus processStatus,
                                                                SingleMessage<TLJsonObject> message) {
        JsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        transactionDetails.put(JsonAttributes.PROCESS_STATUS, processStatus.value());
        transactionDetails.put(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID, message.getMessageProcessingId());
        String keyRelative = message.getPayloadWrapper().getTransactionObjectId();
        context.log().debug("Pausing transaction: " + transaction);
        context.log().debug("Writing transaction workflow to " + keyRelative
                + " pausing with transaction: " + transaction);
        if (transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)) {
            transactionDetails.put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli());
            transaction.put(JsonAttributes.TRANSACTION_DETAILS,
                    WorldviewWorkflowHelper.calculateTransactionProcessingTime(
                            transactionDetails, transaction.getLong(JsonAttributes.LAST_UPDATE_DATE)));
        }
        return context.worldview().tls3().upsert(
                        S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, keyRelative, transaction,
                        S3Options.builder().withEnableOptimisticLocking(true).build())
                .onErrorResumeNext(err -> {
                    if (err instanceof OptimisticLockingException) {
                        context.log().warn("Found the optimisticLockingException while updating transaction object.");
                        return WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(
                                context, transaction, keyRelative);
                    }
                    return Single.error(err);
                })
                .flatMap(resp -> WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(
                        context, transaction, redisClient, false))
                .flatMap(subWorkflowVersionOwner -> WorldviewWorkflowHelper.getWorkflowData(
                        context, subWorkflowVersionOwner.getLeft(),
                        subWorkflowVersionOwner.getMiddle(), redisClient))
                .flatMap(workflowData -> {
                    String pauseMessageType = workflowData.getPauseMessageFlowTypeFqn();
                    if (StringUtils.isNotEmpty(pauseMessageType)) {
                        return pauseTransactionInvokeMessageHandler(context, transaction, pauseMessageType)
                                .onErrorResumeNext(err -> {
                                    context.log().warn("Publishing the fact to app for pauseProcessStatus is failed. "
                                            + "Continuing with legacy behaviour : " + err);
                                    return Single.just(new TLRequestMessageV2()
                                            .withMessageType(TRANSACTION_WORKFLOW_PAUSE_TYPE));
                                });
                    }
                    return Single.just(new TLRequestMessageV2()
                            .withMessageType(TRANSACTION_WORKFLOW_PAUSE_TYPE));
                });
    }

    /**
     * Handles the pausing of a transaction workflow by:
     *
     * @param context      the reactive context holding metadata and logging information
     * @param transaction  the transaction object to be paused
     * @param messageType  the message type used to classify or route the pause message
     * @return a {@link Single} that emits a {@link TLRequestMessageV2} once the pause is initiated
     */
    private Single<TLRequestMessageV2> pauseTransactionInvokeMessageHandler(
            DnpContextRx context, TLJsonObject transaction, String messageType) {
        return createPauseOrErrorFactPayload(transaction)
                .flatMapCompletable(pausePayload ->
                        WorldviewWorkflowHelper.invokePauseMessageHandler(context, pausePayload, messageType))
                .toSingleDefault(new TLRequestMessageV2()
                        .withMessageType(TRANSACTION_WORKFLOW_PAUSE_TYPE));
    }

    /**
     * Creates a pause status fact message for the given transaction.
     *
     * @param transaction the transaction object based on which the pause fact message will be constructed
     * @return a {@link Single} emitting the constructed {@link WorkflowManagerTransactionWorkflowPauseMessagePayloadV1}
     */
    public static Single<WorkflowManagerTransactionWorkflowPauseMessagePayloadV1> createPauseOrErrorFactPayload(
            TLJsonObject transaction) {
        var pauseFactMessageTypeDefinitionData = new com.tracelink.dnp.pojos.workflowmanager
                .transactionworkflowpausemessagepayloadv1.Data();
        var transactionDetailsTypeDefinition = new com.tracelink.dnp.pojos.workflowmanager
                .transactionworkflowpausemessagepayloadv1.TransactionDetailsTypeDefinition();
        WorkflowManagerTransactionWorkflowPauseMessagePayloadV1 pauseMessage =
                new WorkflowManagerTransactionWorkflowPauseMessagePayloadV1()
                        .withData(pauseFactMessageTypeDefinitionData
                        .withCurrentBaseState(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                        .withCurrentSubState(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE))
                        .withPayload(transaction.toString())
                        .withObjectTypeFqn(transaction.getString(JsonAttributes.OBJECT_TYPE))
                        .withCurrentState(transaction.getJsonObject(JsonAttributes.DATA).getString(CURRENT_STATE))
                        .withTransactionObjectId(transaction.getString(JsonAttributes.ID))
                        .withTransactionDetails(transactionDetailsTypeDefinition
                                .withProcessStatus(
                                        transaction.getJsonObject(MPFErrorHandlingUtil.TRANSACTION_DETAILS)
                                                .getString(MPFErrorHandlingUtil.PROCESS_STATUS))
                                .withErrorMessage(
                                        transaction.getJsonObject(MPFErrorHandlingUtil.TRANSACTION_DETAILS)
                                                .getString(MPFErrorHandlingUtil.ERROR_MESSAGE))));
        return Single.just(pauseMessage);
    }

    /**
     * Publishes TWR Transaction processing times metrics to Prometheus
     *
     * @param context        the {@link DnpContextRx} instance containing the context information for the operation
     * @param workflowObject the {@link JsonObject} representing the transaction workflow details it may complete
     *                       normally or with an error
     */
    public static void publishTWRMetrics(DnpContextRx context, JsonObject workflowObject) {
        try {
            TLJsonObject transaction = TLJsonObject.of(workflowObject.getMap());
            Map<String, Object> map = transaction.getMap();
            Object dataObject = map.get(JsonAttributes.DATA);
            Object transactionDetailsObj = map.get(JsonAttributes.TRANSACTION_DETAILS);

            if (dataObject instanceof JsonObject) {
                TLJsonObject data = TLJsonObject.tlMapFrom(workflowObject.getMap().get(JsonAttributes.DATA)).get();
                transaction.put(JsonAttributes.DATA, data);
            }
            if (transactionDetailsObj instanceof JsonObject) {
                TLJsonObject transactionDetails = TLJsonObject.tlMapFrom(
                        workflowObject.getMap().get(JsonAttributes.TRANSACTION_DETAILS)).get();
                transaction.put(JsonAttributes.TRANSACTION_DETAILS, transactionDetails);
            }

            String applicationName = transaction.containsKey(JsonAttributes.SCHEMA_ID)
                    ? transaction.getString(JsonAttributes.SCHEMA_ID).split(":")[0] : "applicationName";
            String twrTransactionId = transaction.containsKey(JsonAttributes.ID)
                    ? transaction.getString(JsonAttributes.ID) : "twrTransactionId";
            String baseObjectType = transaction.containsKey(JsonAttributes.OBJECT_TYPE)
                    ? transaction.getString(JsonAttributes.OBJECT_TYPE) : "baseObjectType";
            String subType = transaction.containsKey(JsonAttributes.SUB_TYPE)
                    ? transaction.getString(JsonAttributes.SUB_TYPE) : "subType";

            TLJsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
            String processStatus =
                    transactionDetails.containsKey(JsonAttributes.PROCESS_STATUS)
                            ? transactionDetails.getString(JsonAttributes.PROCESS_STATUS) : "processStatus";
            long transactionProcessingStartTime =
                    transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)
                            ? transactionDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME) : 0L;
            long transactionPausedStartTime =
                    transactionDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_START_TIME)
                            ? transactionDetails.getLong(JsonAttributes.TRANSACTION_PAUSED_START_TIME) : 0L;
            long transactionPausedDuration =
                    transactionDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_DURATION)
                            ? transactionDetails.getLong(JsonAttributes.TRANSACTION_PAUSED_DURATION) : 0L;
            long transactionProcessingDuration =
                    transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_DURATION)
                            ? transactionDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION) : 0L;

            context.metric().counter(TransactionWorkflowRuntimeMainHandlerV1.class, "TWRTransactionsMetrics",
                            List.of(Pair.of("applicationName", applicationName),
                                    Pair.of("baseObjectType", baseObjectType),
                                    Pair.of("subType", subType),
                                    Pair.of("processStatus", processStatus)))
                    .increment();

            context.metric().timer(TransactionWorkflowRuntimeMainHandlerV1.class, "transactionPausedDuration",
                            List.of(Pair.of("applicationName", applicationName),
                                    Pair.of("baseObjectType", baseObjectType),
                                    Pair.of("subType", subType),
                                    Pair.of("processStatus", processStatus)), true)
                    .record(transactionPausedDuration, TimeUnit.MILLISECONDS);

            context.metric().timer(TransactionWorkflowRuntimeMainHandlerV1.class, "transactionProcessingDuration",
                            List.of(Pair.of("applicationName", applicationName),
                                    Pair.of("baseObjectType", baseObjectType),
                                    Pair.of("subType", subType),
                                    Pair.of("processStatus", processStatus)), true)
                    .record(transactionProcessingDuration, TimeUnit.MILLISECONDS);

            context.metric().timer(TransactionWorkflowRuntimeMainHandlerV1.class, "transactionPausedStartTime",
                            List.of(Pair.of("applicationName", applicationName),
                                    Pair.of("baseObjectType", baseObjectType),
                                    Pair.of("subType", subType),
                                    Pair.of("processStatus", processStatus)), true)
                    .record(transactionPausedStartTime, TimeUnit.MILLISECONDS);

            context.metric().timer(TransactionWorkflowRuntimeMainHandlerV1.class, "transactionProcessingStartTime",
                            List.of(Pair.of("applicationName", applicationName),
                                    Pair.of("baseObjectType", baseObjectType),
                                    Pair.of("subType", subType),
                                    Pair.of("processStatus", processStatus)), true)
                    .record(transactionProcessingStartTime, TimeUnit.MILLISECONDS);

            context.log().debug("TWR transaction metrics published for the Transaction ID: " + twrTransactionId + " "
                    + "transactionProcessingStartTime: " + transactionProcessingStartTime + " & "
                    + "transactionPausedStartTime: " + transactionPausedStartTime);
        } catch (Exception exception) {
            context.log().error("Failed to publish TWR transaction metrics. Ignoring.", exception);
        }
    }

    /**
     * Sends a fact message on pauseMessageType and decider request on errorMessageType based on
     * the provided transaction workflow object and context.
     *
     * @param context        the {@link DnpContextRx} instance containing the context information for the operation
     * @param workflowObject the {@link JsonObject} representing the transaction workflow details
     * @return a {@link Completable} that completes when the operation finishes;
     *                           it may complete normally or with an error
     */
    public Completable sendErrorFact(DnpContextRx context, JsonObject workflowObject) {
        TLJsonObject transaction = TLJsonObject.of(workflowObject.getMap());
        Map<String, Object> map = transaction.getMap();
        Object dataObject = map.get(JsonAttributes.DATA);
        Object transactionDetailsObj = map.get(JsonAttributes.TRANSACTION_DETAILS);

        if (dataObject instanceof JsonObject) {
            TLJsonObject data = TLJsonObject.tlMapFrom(workflowObject.getMap().get(JsonAttributes.DATA)).get();
            transaction.put(JsonAttributes.DATA, data);
        }
        if (transactionDetailsObj instanceof JsonObject) {
            TLJsonObject transactionDetails = TLJsonObject.tlMapFrom(
                    workflowObject.getMap().get(JsonAttributes.TRANSACTION_DETAILS)).get();
            transaction.put(JsonAttributes.TRANSACTION_DETAILS, transactionDetails);
        }

        return createPauseOrErrorFactPayload(transaction)
                .flatMapCompletable(errorFactPayload ->
                        getWorkflowData(context, transaction)
                                .flatMapCompletable(workflowData -> {
                                    String pauseMessageType = workflowData.getPauseMessageFlowTypeFqn();
                                    return StringUtils.isNotEmpty(pauseMessageType)
                                                    ? WorldviewWorkflowHelper.invokePauseMessageHandler(context,
                                                    errorFactPayload, pauseMessageType)
                                                    : Completable.complete();

                                })
                )
                .doOnError(err -> {
                    context.log().warn(() -> "Failed while the publishing the fact on pause message type.",
                            err);
                }).onErrorComplete();
    }


    /**
     * Sends an error-related decider request for a transaction workflow.
     *
     * @param context
     *        the {@link DnpContextRx} used to access transport, Redis, and workflow services
     * @param workflowObject
     *        the workflow transaction object containing error context and metadata
     *
     * @return a {@link Single} emitting {@link TLDeciderReturnV2} upon successful
     *         execution of the error decider request
     */
    public Single<TLDeciderReturnV2> sendErrorDeciderRequest(DnpContextRx context, JsonObject workflowObject) {
        TLJsonObject transaction = TLJsonObject.of(workflowObject.getMap());
        Map<String, Object> map = transaction.getMap();
        Object dataObject = map.get(JsonAttributes.DATA);
        Object transactionDetailsObj = map.get(JsonAttributes.TRANSACTION_DETAILS);

        if (dataObject instanceof JsonObject) {
            TLJsonObject data = TLJsonObject.tlMapFrom(workflowObject.getMap().get(JsonAttributes.DATA)).get();
            transaction.put(JsonAttributes.DATA, data);
        }
        if (transactionDetailsObj instanceof JsonObject) {
            TLJsonObject transactionDetails = TLJsonObject.tlMapFrom(
                    workflowObject.getMap().get(JsonAttributes.TRANSACTION_DETAILS)).get();
            transaction.put(JsonAttributes.TRANSACTION_DETAILS, transactionDetails);
        }

        List<TLRequestMessageV2> requestList = new ArrayList();
        TLDeciderReturnV2 deciderReturnV2 = new TLDeciderReturnV2();
        return getWorkflowData(context, transaction)
                .flatMap(workflowData -> {
                    String errorMessageType = workflowData.getErrorMessageFlowTypeFqn();
                    String errorMessageService = workflowData.getErrorMessageFlowService();

                    if (StringUtils.isNotBlank(errorMessageType)) {
                        TLRequestMessageV2 requestMessageV2 = new TLRequestMessageV2();
                        requestMessageV2.setMessageService(errorMessageService);
                        requestMessageV2.setMessageType(errorMessageType);
                        requestMessageV2.setPayload(transaction);
                        requestList.add(requestMessageV2);
                        deciderReturnV2.setRequestList(requestList);
                    }

                    if (requestList.isEmpty()) {
                        return Single.error(new InternalServerErrorException(
                                "ErrorMessageType is not defined in workflowVersion."));
                    }
                    return Single.just(deciderReturnV2);
                })
                .doOnError(err -> {
                    context.log().warn(() -> "Failed while the sending the decider request.",
                            err);
                });
    }


    /**
     * Handles schema validation or processing errors for TPA transactions and prepares
     * the appropriate error response to be sent back to MPF.
     *
     * @param context        DNP reactive context containing request-scoped metadata
     * @param transaction    Transaction payload being processed
     * @param deciderMessage Decider message that will be updated or returned with error details
     * @param err            Exception or error encountered during processing
     * @return               A {@link Single} emitting the updated {@link TLRequestMessageV2}
     *                       containing the appropriate error details
     */
    private Single<TLRequestMessageV2> handleErrorTPA(
            DnpContextRx context, TLJsonObject transaction,
            TLRequestMessageV2 deciderMessage, Throwable err) {

        return getWorkflowData(context, transaction)
                .flatMap(workflowData -> {
                    String errorMessageType = workflowData.getErrorMessageFlowTypeFqn();
                    String errorMessageService = workflowData.getErrorMessageFlowService();
                    if (StringUtils.isNotBlank(errorMessageType) && StringUtils.isNotBlank(errorMessageService)) {
                        context.log().debug("S3 upsert or CTPA execution failed, but error handler configured. "
                                + "Routing to {}/{}", errorMessageService, errorMessageType);
                        JsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
                        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR);
                        String errorMessage = err.getMessage();
                        transactionDetails.put(ERROR_MESSAGE, errorMessage);

                        return (errorMessage.contains("validation-failed") || errorMessage.contains("schema validation")
                                ? Completable.complete()
                                : sendErrorFact(context, transaction))
                                .andThen(
                                        Single.fromCallable(() ->
                                                deciderMessage
                                                        .withMessageService(errorMessageService)
                                                        .withMessageType(errorMessageType)
                                        )
                                );
                    }
                    if (err instanceof Try.NonFatalException) {
                        context.log().warn("Try.NonFatalException {}", err.getMessage());
                        return Single.error(new ValidationException(
                                "Validation failed: " + err.getMessage()));
                    }
                    return Single.error(err);
                });
    }
}
