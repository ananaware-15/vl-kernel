package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.exceptions.InvalidTransitionConditionsException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.models.TLCollectionImpl;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.networkadminclient.NetworkAdminClient;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import io.reactivex.Observable;
import io.reactivex.Single;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.INVALID_TRANSITION;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.VALIDATION_FAILED;

/**
 * Transaction Workflow runtime layer (TWR) Transition handler (performs workflow transitions)
 * Created by jlamendola on 09Nov2022
 */
public class TransactionWorkflowRuntimeTransitionHandlerV1 implements TLTransactionWorkflowRuntimeHandlerRx
        <SingleMessage<TLJsonObject>> {

    public static final String SENDER_NETWORK_NODE_ID = "senderNetworkNodeId";
    public static final String B2B_TRANSACTION = "b2bTransaction";
    private RedisClient redisClient;

    /**
     * Allows the runtime handler to be initialized with a RedisClient.
     *
     * @param client RedisClient
     * @return itself
     */
    public TransactionWorkflowRuntimeTransitionHandlerV1 withRedisClient(RedisClient client) {
        this.redisClient = client;
        return this;
    }

    @Override
    public Single<TLDeciderReturnV2> processMessage(
            DnpContextRx context, SingleMessage<TLJsonObject> message) {
        context.log().debug("TRANSACTION WORKFLOW RUNTIME transition handler this time");
        TLDeciderReturnV2 response = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        TLJsonObject transactionPayload = message.getPayload();
        String messageProcessingId = message.getMessageProcessingId();
        return WorldviewWorkflowHelper.handleIdempotencyCheck(context, message.getPayloadWrapper().getMessageType(),
                        messageProcessingId, response, transactionPayload)
                        .flatMap(resp -> {
                            if (resp.getActionType().equals(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)) {
                                return Single.just(resp);
                            }
                            return handleB2bPartnerInteractions(context, transactionPayload)
                                    .flatMap(transaction -> {
                                        if (StringUtils.isNotEmpty(transaction.getString(JsonAttributes.ID))) {
                                            String id = WorldviewWorkflowHelper
                                                    .convertGuidToS3Identifier(transaction.getString(JsonAttributes.ID),
                                                            transaction.getString(JsonAttributes.OBJECT_TYPE));
                                            transaction.put(JsonAttributes.ID, id);
                                        }
                                        return processTransactionAndGenerateResponse(context, message, transaction);
                                    });
                        });
    }

    /**
     * Processes the given transaction, transitions the associated workflow,
     * and generates the formatted response.
     *
     * @param context     the reactive execution context containing logging and request-scoped metadata
     * @param message     the incoming single message wrapper containing payload and transaction metadata
     * @param transaction the transaction JSON object to process and transition
     *
     * @return a {@link Single} emitting {@link TLDeciderReturnV2} representing
     *         the final workflow response, or an error if workflow transition fails
     */
    private Single<TLDeciderReturnV2> processTransactionAndGenerateResponse(DnpContextRx context,
                                                                    SingleMessage<TLJsonObject> message,
                                                                    TLJsonObject transaction) {
        TLJsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        return addTransactionProcessingFields(context, message, transaction)
                .onErrorResumeNext(err -> {
                    transactionDetails.put(
                            JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
                    context.log().warn("Error while adding transaction processing fields: "
                            + err.getMessage());
                    return Single.just(transaction);
                })
                .flatMap(transactionResp -> transitionWorkflow(context, transaction, message))
                .flatMap(value -> formatResponse(context, message,
                        Pair.of(message.getPayloadWrapper().getMessageService(),
                                MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE),
                        transaction))
                .onErrorResumeNext(error -> {
                    context.log().error("Failed during the transitionWorkflow processing due to: ",
                            error);
                    if (StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())) {
                        String id = WorldviewWorkflowHelper.convertGuidToS3Identifier(
                                transaction.getString(JsonAttributes.ID),
                                transaction.getString(JsonAttributes.SCHEMA_ID));
                        id = WorldviewWorkflowHelper.getKeyRelativeFromTransaction(id);
                        ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper())
                                .setTransactionObjectId(id);
                        context.log().debug("onErrorResumeNext: Adding Transaction reference {} to "
                                + "new transaction.", id);
                    }
                    return Single.error(error);
                });
    }

    /**
     * Adds transaction processing fields (such as processing start time, duration, and pause duration)
     * to the given transaction object if they are defined in the corresponding object schema.
     * <p>
     * This method first checks whether the transaction's schema supports the required processing
     * fields. If supported, the fields are added or updated accordingly in the transaction payload.
     * If the schema does not support these fields or an error occurs during field addition,
     * the method ensures graceful handling to allow the workflow to continue.
     * </p>
     *
     * @param context     the {@link DnpContextRx} containing configuration, logging, and client context
     * @param message     the {@link SingleMessage} wrapper containing the transaction message payload
     * @param transaction the {@link TLJsonObject} representing the current transaction data
     * @return a {@link Single} emitting the updated {@link TLJsonObject} after adding the
     *         transaction processing fields, or the original transaction if fields are not applicable
     */
    private Single<TLJsonObject> addTransactionProcessingFields(
            DnpContextRx context, SingleMessage<TLJsonObject> message, TLJsonObject transaction) {
        TLJsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        if (transactionDetails.getString(JsonAttributes.PROCESS_STATUS)
                .equals(TransactionProcessStatus.SUBMITTED.value())) {
            transactionDetails.put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli());
            if (!transactionDetails.getBoolean(JsonAttributes.IS_RESPONSE_SENT, Boolean.FALSE)) {
                transactionDetails.put(JsonAttributes.IS_RESPONSE_SENT, Boolean.FALSE);
            }
        }
        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
        return Single.just(transaction);

    }

    /**
     * Transitions a message flow to the next state.
     *
     * @param context  DNP Context
     * @param transaction Current state information
     * @param message  message being processed
     * @return Updated state information
     */
    private Single<Pair<WorkflowData.Transition, TLJsonObject>> transitionWorkflow(
            DnpContextRx context, TLJsonObject transaction, SingleMessage<TLJsonObject> message) {
        context.log().debug("TWF Status after fetch: {}", transaction.toString());
        String transactionObjectId = message.getPayloadWrapper().getTransactionObjectId();
        boolean useBeginState = StringUtils.isEmpty(transactionObjectId);
        return getWorkflowAndNextStates(context, transaction, useBeginState)
                .flatMap(workflowNextStatesOwner -> {
                    if (workflowNextStatesOwner.getMiddle().isEmpty()) {
                        context.log().debug("TWF NO NEXT STATE WE'RE DONE");
                        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE.value());
                        removeTransactionNullOrEmptyFields(transaction);
                        TLJsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
                        if (transactionDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 0L) > 0) {
                            transaction.put(JsonAttributes.TRANSACTION_DETAILS,
                                    WorldviewWorkflowHelper.calculateTransactionProcessingTime(
                                            transactionDetails, transaction.getLong(JsonAttributes.LAST_UPDATE_DATE)));
                        }
                        context.log().debug("Writing transaction workflow to "
                                + transactionObjectId + " transition with transaction: " + transaction);
                        return context.worldview().tls3().upsert(
                                        S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, transactionObjectId, transaction,
                                        S3Options.builder().withEnableOptimisticLocking(true).build())
                                .onErrorResumeNext(err -> {
                                    String errMessage = err.getMessage();
                                    if (errMessage != null && errMessage.contains(VALIDATION_FAILED)
                                            && (transactionDetails.containsKey(
                                            JsonAttributes.TRANSACTION_PROCESSING_START_TIME)
                                            || transactionDetails.containsKey(
                                            JsonAttributes.TRANSACTION_PROCESSING_DURATION)
                                            || transactionDetails.containsKey(
                                            JsonAttributes.TRANSACTION_PAUSED_START_TIME)
                                            || transactionDetails.containsKey(
                                            JsonAttributes.TRANSACTION_PAUSED_DURATION)
                                            || transactionDetails.containsKey(
                                            JsonAttributes.IS_RESPONSE_SENT))) {
                                        context.log().warn("Schema validation failed for "
                                                + "transactionProcessingStartTime or isResponseSent, "
                                                + "skipping field addition.");
                                        return WorldviewWorkflowHelper.removeTransactionProcessingFieldsUpdateIntoS3(
                                                context, transaction, transactionObjectId, errMessage, useBeginState);
                                    }
                                    if (err instanceof OptimisticLockingException) {
                                        context.log().warn("Found the optimisticLockingException while "
                                                + "updating transaction object.");
                                        return WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(
                                                context, transaction,
                                                transactionObjectId);
                                    }
                                    return Single.error(err);
                                })
                                .flatMap(response -> Single.just(Pair.of(null, transaction)));
                    } else if (useBeginState) {
                        return handleBeginTransaction(context, transaction, workflowNextStatesOwner,
                                transactionObjectId);
                    } else {
                        return processValidTransition(context, transaction, message, workflowNextStatesOwner);
                    }
                });
    }

    /**
     * Tries to find the next valid workflow state to transition to. Will pause if 0 or more than 1 transitions
     * are deemed valid.
     *
     * @param context DNP Context
     * @param transaction Workflow object
     * @param message request message
     * @param workflowNextStatesOwner Workflow information
     * @return Pair of transition, transaction
     */
    private Single<Pair<WorkflowData.Transition, TLJsonObject>> processValidTransition(
            DnpContextRx context, TLJsonObject transaction, SingleMessage<TLJsonObject> message,
            Triple<WorkflowData, List<WorkflowUtils.WorkflowState>, String> workflowNextStatesOwner) {
        return Observable.fromIterable(workflowNextStatesOwner.getMiddle())
                .toMap(WorkflowUtils.WorkflowState::getBaseState, state -> workflowNextStatesOwner.getMiddle().stream()
                        .filter(nextState -> StringUtils.equals(nextState.getBaseState(), state.getBaseState()))
                        .collect(Collectors.toList()))
                .flatMap(updatedStateMap -> evaluateBaseTransitionConditions(
                        context, message, transaction, updatedStateMap, workflowNextStatesOwner.getRight())
                        .flatMap(conditions -> evaluateCustomTransitionConditions(
                                context, workflowNextStatesOwner.getLeft(), transaction, conditions, message,
                                updatedStateMap))
                        .flatMap(evaluatedConditions -> {
                            String transactionObjectId = message.getPayloadWrapper().getTransactionObjectId();
                            return processWorkflow(context, transaction, workflowNextStatesOwner.getLeft(),
                                    evaluatedConditions, false, transactionObjectId);
                        }));
    }

    /**
     * Starts a transaction from the Begin state to the starting state.
     *
     * @param context DNP Context
     * @param transaction Workflow object
     * @param workflowNextStatesOwner workflow data
     * @param transactionObjectId     Transaction object identifier
     * @return Pair of transition and transaction object
     */
    private Single<Pair<WorkflowData.Transition, TLJsonObject>> handleBeginTransaction(
            DnpContextRx context, TLJsonObject transaction,
            Triple<WorkflowData, List<WorkflowUtils.WorkflowState>, String> workflowNextStatesOwner,
            String transactionObjectId) {

        context.log().debug("Begining; here's the next possible states: {}", workflowNextStatesOwner.getMiddle());

        Single<WorkflowUtils.WorkflowState> startingState;

        if (StringUtils.isEmpty(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))) {
            context.log().debug("Multiple starting states, one not specified");
            if (workflowNextStatesOwner.getMiddle().size() > 1) {
                // Multiple next states
                startingState = WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(
                                context, transaction, redisClient, false)
                        .flatMap(subWorkflowVerOwner ->
                                WorldviewWorkflowHelper.getDefaultStartingBaseAndSubState(context,
                                        subWorkflowVerOwner.getMiddle(), subWorkflowVerOwner.getLeft(), redisClient));
            } else {
                context.log().debug("Actually there was only one next state");
                startingState = Single.just(new WorkflowUtils.WorkflowState(
                        workflowNextStatesOwner.getMiddle().get(0).getBaseState(),
                        workflowNextStatesOwner.getMiddle().get(0).getSubState(),
                        workflowNextStatesOwner.getMiddle().get(0).getBaseStateDisplayName(),
                        workflowNextStatesOwner.getMiddle().get(0).getSubStateDisplayName()));
            }
        } else {
            context.log().debug("Starting state specified.");
            startingState = Single.fromCallable(() ->
                    workflowNextStatesOwner.getMiddle().stream()
                            .filter(possibleNextState ->
                                    StringUtils.equals(
                                            transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                            possibleNextState.getBaseState())
                                            && !WorldviewWorkflowHelper.isSubStateChanged(
                                            transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                                            possibleNextState.getSubState()))
                            .findAny()
                            .orElseThrow(() -> new ValidationException(
                                    WorldviewWorkflowHelper.getInvalidTransitionError(
                                    BEGIN_STATE, null,
                                    transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                    transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                                    WorldviewWorkflowHelper.getObjectTypeFromJson(context, transaction)))));
        }

        return startingState.flatMap(state -> {
            context.log().debug("And we found starting state: {}", state);

            // Build condition
            CommonConditionV1 condition = new CommonConditionV1().withData(new Data()
                            .withToState(new WorkflowState()
                                    .withBaseState(state.getBaseState())
                                    .withSubState(state.getSubState()))
                            .withFromState(new WorkflowState().withBaseState(BEGIN_STATE))
                            .withObjectType(transaction.getString(JsonAttributes.OBJECT_TYPE))
                            .withPayloadRef(transaction.toString()))
                    .withAdditionalProperty(ROUTE_OWNER_ID, workflowNextStatesOwner.getRight());

            context.log().debug("Resulting condition: {}", condition);

            return processWorkflow(context, transaction, workflowNextStatesOwner.getLeft(),
                    List.of(condition), true, transactionObjectId);
        });
    }

    /**
     * If processing for a subworkflow, creates the sub state transition conditions objects and evaluates them.
     *
     * @param context                   context
     * @param workflowData              Workflow information
     * @param transaction               object state information
     * @param conditions                list of evaluated base conditions
     * @param message                   message being processed
     * @param updatedStateMap           maps base states to all state transitions from that state
     * @return single list of successful conditions
     */
    private Single<List<CommonConditionV1>> evaluateCustomTransitionConditions(
            DnpContextRx context, WorkflowData workflowData,
            TLJsonObject transaction, List<CommonConditionV1> conditions, SingleMessage<TLJsonObject> message,
            Map<String, List<WorkflowUtils.WorkflowState>> updatedStateMap) {
        if (Objects.nonNull(workflowData.getSubWorkflow())
                && !StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())) {
            return createSubConditions(conditions, message, transaction, updatedStateMap)
                    .flatMap(nextStateConditionList ->
                            0 == conditions.size() ? Single.just(conditions)
                                    : evaluateConditionSnippet(
                                            workflowData, nextStateConditionList, transaction, context));
        } else {
            return Single.just(conditions);
        }
    }

    /**
     * For each condition, construct new conditions for each state
     * of the base state that passed its condition evaluation.
     *
     * @param conditions        list of evaluated base conditions
     * @param message           message being processed
     * @param transaction       current state information
     * @param updatedStateMap   maps base states to all state transitions from that state
     * @return Single list of substate transition conditions
     */
    private Single<List<CommonConditionV1>> createSubConditions(
            List<CommonConditionV1> conditions, SingleMessage<TLJsonObject> message, TLJsonObject transaction,
            Map<String, List<WorkflowUtils.WorkflowState>> updatedStateMap) {
        return Observable.fromIterable(conditions)
                .map(condition -> updatedStateMap.get(
                                condition.getData().getToState().getBaseState())
                        .stream()
                        .map(nextState -> new CommonConditionV1()
                                .withId(message.getMessageProcessingId())
                                .withData(new Data()
                                        .withObjectType(transaction.getString(JsonAttributes.OBJECT_TYPE))
                                        .withPayloadRef(Json.encode(message.getPayload()).get())
                                        .withFromState(new WorkflowState()
                                                .withBaseState(transaction.getString(
                                                        JsonAttributes.WORKFLOW_BASE_STATE))
                                                .withSubState(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                                        .withToState(new WorkflowState()
                                                .withBaseState(nextState.getBaseState())
                                                .withSubState(nextState.getSubState()))))
                        .collect(Collectors.toList()))
                .flatMapIterable(i -> i)
                .toList();
    }

    /**
     * Invoke the condition snippets for each condition
     *
     * @param workflowData  - workflow data
     * @param conditions    - list of conditions
     * @param transaction   - Transaction details
     * @param context       - context
     * @return List of successful condition snippets, or the list of conditions passed in if no subworkflow.
     */
    private Single<List<CommonConditionV1>> evaluateConditionSnippet(
            WorkflowData workflowData, List<CommonConditionV1> conditions, TLJsonObject transaction,
            DnpContextRx context) {
        if (Objects.nonNull(workflowData.getSubWorkflow())) {
            return Observable.fromIterable(conditions)
                    .flatMapSingle(condition ->
                            invokeConditionSnippet(context, condition, transaction, workflowData)
                                    .map(success -> Pair.of(condition, success)))
                    .toList()
                    .map(list -> list.stream().filter(Pair::getRight).map(Pair::getLeft)
                            .collect(Collectors.toList()));
        } else {
            return Single.just(conditions);
        }
    }

    /**
     * Invokes the javascript condition snippet.
     *
     * @param context      - context
     * @param condition    - condition object
     * @param transaction  - transaction details
     * @param workflowData - custom transitions with snippets
     * @return Single boolean
     */
    private Single<Boolean> invokeConditionSnippet(
            DnpContextRx context, CommonConditionV1 condition, TLJsonObject transaction, WorkflowData workflowData) {
        return WorldviewWorkflowHelper.executeConditionJavaScript(
                        WorldviewWorkflowHelper.getObjectTypeFromJson(context, transaction),
                        condition.getData().getToState(),
                        new WorkflowState()
                                .withBaseState(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE)),
                        condition, context, workflowData)
                .andThen(Single.defer(() -> Single.just(true)))
                .onErrorResumeNext(error -> {
                    context.metric().counter(CommonTransitionV1.class, "transitionErrorCount",
                            List.of(Pair.of("workflowType", GlobalConstants.WorkflowType.MESSAGE_FLOW.name()),
                                    Pair.of("workflowObjectType", transaction.getString(JsonAttributes.OBJECT_TYPE)),
                                    Pair.of("error", WorldviewWorkflowHelper.getErrorType(error)))).increment();
                    return StringUtils.contains(error.getMessage(), INVALID_TRANSITION)
                            ? Single.just(false) : Single.error(error);
                });
    }

    /**
     * If exactly 1 condition succeeded, process the transition. Otherwise, pause the message flow.
     *
     * @param context                DNP Context
     * @param transaction            Current state information
     * @param workflow               Workflow and next states
     * @param conditions             List of condition evaluations
     * @param isBeginTransition      flag if we are transitioning from begin
     * @param transactionObjectId    Transaction object identifier
     * @return Transition information and updated message flow state
     */
    private Single<Pair<WorkflowData.Transition, TLJsonObject>> processWorkflow(
            DnpContextRx context, TLJsonObject transaction, WorkflowData workflow,
            List<CommonConditionV1> conditions, boolean isBeginTransition, String transactionObjectId) {
        context.log().debug("List of condition results: {}", conditions.toString());
        context.log().debug("TRANSACTION WORKFLOW: List of condition results: {}", conditions.toString());
        return 1 != conditions.size() ? failTransactionWorkflow(context, transaction, transactionObjectId, conditions)
                : WorldviewWorkflowHelper.findPerformedTransition(context, conditions.get(0), workflow, transaction)
                .flatMap(result -> performTransition(context, transaction, conditions.get(0), isBeginTransition)
                        .map(ign -> Pair.of(result.getLeft(), (TLJsonObject) result.getRight())));
    }

    /**
     * Log error for pause and return the pause fact info in the error message. Use error to terminate MF processing.
     *
     * @param context                DNP Context
     * @param transaction            Current state information
     * @return Error to terminate MF
     */
    private Single<Pair<WorkflowData.Transition, TLJsonObject>> failTransactionWorkflow(
            DnpContextRx context, TLJsonObject transaction, String transactionObjectId,
            List<CommonConditionV1> conditions) {
        JsonObject elasticSearchJson = WorldviewWorkflowHelper.getElasticSearchJson(context, transaction);
        context.log().debug("Writing transaction workflow to " + transactionObjectId
                + " failing with transaction: " + transaction);
        HashSet<String> uniqueTransitions = new HashSet<>();
        conditions.forEach(condition -> {
            Data conditionData = condition.getData();
            WorkflowState conditionDataFromState = conditionData.getFromState();
            WorkflowState conditionDataToState = conditionData.getToState();
            String fromStateBaseState = conditionDataFromState.getBaseState();
            String fromStateSubState = conditionDataFromState.getSubState();
            String toStateBaseState = conditionDataToState.getBaseState();
            String toStateSubState = conditionDataToState.getSubState();
            String fromState = ((fromStateSubState == null)
                    ? fromStateBaseState :
                    "{" + fromStateBaseState + ", " + fromStateSubState + "}");
            String toState = ((toStateSubState == null)
                    ? toStateBaseState :
                    "{" + toStateBaseState + ", " + toStateSubState + "}");
            uniqueTransitions.add(toState);
        });
        String uniqueTransitionStates = StringUtils.join(uniqueTransitions.stream()
                .sorted().iterator(), ", ");
        String finalErrorMessage = "Zero or More than 1 Conditional Handlers returned True."
                + " The following transitions would be valid: [" + uniqueTransitionStates + "]";
        return context.worldview().tls3().upsert(
                        S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, transactionObjectId, transaction,
                        S3Options.builder().withEnableOptimisticLocking(true).build())
                .onErrorResumeNext(err -> {
                    String errMessage = err.getMessage();
                    TLJsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
                    if (errMessage != null && errMessage.contains(VALIDATION_FAILED)
                            && (transactionDetails.containsKey(
                            JsonAttributes.TRANSACTION_PROCESSING_START_TIME)
                            || transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_DURATION)
                            || transactionDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_START_TIME)
                            || transactionDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_DURATION)
                            || transactionDetails.containsKey(JsonAttributes.IS_RESPONSE_SENT))) {
                        context.log().warn("Schema validation failed for "
                                + "transactionProcessingStartTime or isResponseSent, skipping field addition.");
                        return WorldviewWorkflowHelper.removeTransactionProcessingFieldsUpdateIntoS3(
                                context, transaction, transactionObjectId, errMessage, false);
                    }
                    if (err instanceof OptimisticLockingException) {
                        context.log().warn(
                                "Found the optimisticLockingException while updating transaction object.");
                        return WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(
                                context, transaction, transactionObjectId);
                    }
                    return Single.error(err);
                })
                .flatMap(ignored -> Single.error(new InvalidTransitionConditionsException(
                        finalErrorMessage)));
    }

    /**
     * Gets the workflow information and the list of next states for the object.
     *
     * @param context       DNP context
     * @param transaction   Current state information
     * @param useBeginState If the transaction is being created
     * @return Pair of the whole workflow and list of next states
     */
    private Single<Triple<WorkflowData, List<WorkflowUtils.WorkflowState>, String>> getWorkflowAndNextStates(
            DnpContextRx context, TLJsonObject transaction, boolean useBeginState) {
        return WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(
                        context, transaction, redisClient, false)
                .flatMap(subWorkflowVersionOwner -> StringUtils.isEmpty(subWorkflowVersionOwner.getMiddle())
                        ? handleNoWfVersionFound(context, transaction.getString(JsonAttributes.OBJECT_TYPE))
                        : WorldviewWorkflowHelper.getWorkflowData(
                                        context, subWorkflowVersionOwner.getLeft(), subWorkflowVersionOwner.getMiddle(),
                                        redisClient)
                                .flatMap(workflow ->
                                        WorldviewWorkflowHelper.getNextStatesInWorkflow(
                                                context, subWorkflowVersionOwner.getLeft(),
                                                        useBeginState ? BEGIN_STATE
                                                        : transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                                        useBeginState ? null
                                                        : transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                                                        workflow)
                                        .map(nextStates -> Triple.of(
                                                workflow, nextStates, subWorkflowVersionOwner.getRight()))));
    }

    /**
     * Calls the interactive workflow post-transition logic for a workflow transition.
     *
     * @param context   DNP Context
     * @param transaction  Status to update
     * @param condition To-State information
     * @param isBeginTransition flag if we are transitioning from begin
     * @return True if handler execution successful
     */
    private Single<WriteResult> performTransition(
            DnpContextRx context, TLJsonObject transaction, CommonConditionV1 condition, boolean isBeginTransition) {
        context.log().debug(" Last condition log: {}", condition);
        transaction.put(JsonAttributes.WORKFLOW_BASE_STATE, condition.getData().getToState().getBaseState());
        transaction.put(JsonAttributes.WORKFLOW_SUB_STATE, condition.getData().getToState().getSubState());
        if (StringUtils.isEmpty(transaction.getString(JsonAttributes.ID))) {
            String id = WorldviewWorkflowHelper
                    .generateTransactionS3Id(transaction.getString(JsonAttributes.SCHEMA_ID));
            transaction.put(JsonAttributes.ID, id);
        }
        String id = WorldviewWorkflowHelper.convertGuidToS3Identifier(transaction.getString(JsonAttributes.ID),
                transaction.getString(JsonAttributes.SCHEMA_ID));
        context.log().debug("performTransition Transaction Id: " + id);
        removeTransactionNullOrEmptyFields(transaction);
        TLJsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        if (transactionDetails.getLong(
                JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 0L) > 0 && isBeginTransition) {
            transaction.put(JsonAttributes.TRANSACTION_DETAILS,
                    WorldviewWorkflowHelper.calculateTransactionProcessingTime(
                            transactionDetails, transactionDetails.getLong(
                                    JsonAttributes.TRANSACTION_PROCESSING_START_TIME)));
        }
        if (transactionDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 0L) > 0
                && !isBeginTransition) {
            transaction.put(JsonAttributes.TRANSACTION_DETAILS,
                    WorldviewWorkflowHelper.calculateTransactionProcessingTime(
                            transactionDetails, transaction.getLong(JsonAttributes.LAST_UPDATE_DATE)));
        }

        String keyRelative = WorldviewWorkflowHelper.getKeyRelativeFromTransaction(id);
        context.log().debug("Writing transaction workflow to " + keyRelative
                + " isBegin: " + isBeginTransition + " with transaction: " + transaction);
        return context.worldview().tls3().upsert(
                        S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, keyRelative, transaction,
                        S3Options.builder().withEnableOptimisticLocking(true).build())
                .onErrorResumeNext(err -> {
                    String errMessage = err.getMessage();
                    if (errMessage != null && errMessage.contains(VALIDATION_FAILED)
                            && (transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)
                            || transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_DURATION)
                            || transactionDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_START_TIME)
                            || transactionDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_DURATION)
                            || transactionDetails.containsKey(JsonAttributes.IS_RESPONSE_SENT))) {
                        context.log().warn("Schema validation failed for transactionProcessingStartTime "
                                + "or isResponseSent, skipping field addition.");
                        return WorldviewWorkflowHelper.removeTransactionProcessingFieldsUpdateIntoS3(
                                context, transaction, keyRelative, errMessage, isBeginTransition);
                    }
                    if (err instanceof OptimisticLockingException) {
                        context.log().warn(
                                "Found the optimisticLockingException while updating transaction object.");
                        return WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(
                                context, transaction, keyRelative);
                    }
                    return Single.error(err);
                });
    }

    /**
     * Checks transaction optional fields and remove them from the json object if null or empty.
     *
     * @param transaction - transaction json object
     */
    private void removeTransactionNullOrEmptyFields(TLJsonObject transaction) {
        if (StringUtils.isBlank(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))) {
            transaction.remove(JsonAttributes.WORKFLOW_BASE_STATE);
        }
        if (StringUtils.isBlank(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
            transaction.remove(JsonAttributes.WORKFLOW_SUB_STATE);
        }
        JsonObject transactionDetails = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        if (transactionDetails == null) {
            transaction.remove(JsonAttributes.TRANSACTION_DETAILS);
        } else {
            if (StringUtils.isBlank(transactionDetails.getString(JsonAttributes.PROCESS_STATUS))) {
                transactionDetails.remove(JsonAttributes.PROCESS_STATUS);
            }
            if (StringUtils.isBlank(transactionDetails.getString(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID))) {
                transactionDetails.remove(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID);
            }
            if (StringUtils.isBlank(transactionDetails.getString(JsonAttributes.MESSAGE_SERVICE))) {
                transactionDetails.remove(JsonAttributes.MESSAGE_SERVICE);
            }
            if (StringUtils.isBlank(transactionDetails.getString(JsonAttributes.BASE_TRANSITION_POST_ACTION))) {
                transactionDetails.remove(JsonAttributes.BASE_TRANSITION_POST_ACTION);
            }
            if (StringUtils.isBlank(transactionDetails.getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION))) {
                transactionDetails.remove(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION);
            }
            transaction.put(JsonAttributes.TRANSACTION_DETAILS, transactionDetails);
        }
    }

    /**
     * For a list of possible next states, perform the interactive workflow condition flow on all of them.
     * The idea is one of these returns true, and that's the true next state. If 0 or more than 1 do, MF is paused.
     *
     * @param context    DNP Context
     * @param message    Object payload info
     * @param transaction   current state info
     * @param nextStates Map of base state name and list of next states with that base state
     * @param owner      owner for Workflow
     * @return List of (hopefully 1) successfully condition
     */
    private Single<List<CommonConditionV1>> evaluateBaseTransitionConditions(
            DnpContextRx context, SingleMessage<TLJsonObject> message, TLJsonObject transaction,
            Map<String, List<WorkflowUtils.WorkflowState>> nextStates, String owner) {
        return Observable.fromIterable(nextStates.entrySet())
                .flatMapSingle(nextState -> {
                    CommonConditionV1 condition = new CommonConditionV1()
                            .withAdditionalProperty(ROUTE_OWNER_ID, owner);
                    return invokeConditionHandler(context, condition, message, transaction, nextState.getValue().get(0))
                            .map(success -> Pair.of(condition, success));
                })
                .toList()
                .map(list -> list.stream().filter(Pair::getRight).map(Pair::getLeft)
                        .collect(Collectors.toList()));
    }

    /**
     * Calls the condition event handler the same way as an interactive workflow.
     *
     * @param context     DNP context
     * @param condition   Condition object passed into transition event handling later
     * @param message     Payload information
     * @param transaction Current state
     * @param nextState   Next state to evaluate
     * @return True if successful, false if unsuccessful (if 2 or more are true, pause).
     */
    private Single<Boolean> invokeConditionHandler(
            DnpContextRx context, CommonConditionV1 condition, SingleMessage<TLJsonObject> message,
            TLJsonObject transaction, WorkflowUtils.WorkflowState nextState) {
        return Json.encode(message.getPayload()).toSingle()
                .map(payload -> condition.withId(message.getMessageProcessingId())
                        .withData(new Data()
                                .withObjectType(transaction.getString(JsonAttributes.OBJECT_TYPE))
                                .withPayloadRef(payload)
                                .withFromState(new WorkflowState()
                                        .withBaseState(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                        .withSubState(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                                .withToState(new WorkflowState()
                                        .withBaseState(nextState.getBaseState())
                                        .withSubState(nextState.getSubState()))))
                //The Begin transition has no conditions, and can only transition to 1 state.
                //The code needs to execute this far to populate the condition object for the transition handling.
                .flatMap(ign -> StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())
                        ? Single.just(true)
                        : WorldviewWorkflowHelper.sendConditionEvent(context, condition, redisClient)
                        .andThen(Single.just(true))
                        .onErrorResumeNext(error -> {
                            context.metric().counter(CommonTransitionV1.class, "transitionErrorCount",
                                    List.of(Pair.of("workflowType",
                                                    GlobalConstants.WorkflowType.MESSAGE_FLOW.name()),
                                            Pair.of("workflowObjectType",
                                                    transaction.getString(JsonAttributes.OBJECT_TYPE)),
                                            Pair.of("error", WorldviewWorkflowHelper.getErrorType(error))))
                                    .increment();
                            return StringUtils.contains(error.getMessage(), INVALID_TRANSITION)
                                    ? Single.just(false) : Single.error(error);
                        }));
    }

    /**
     * Handles the error that a workflow wasn't found for a message flow that was triggered.
     *
     * @param context DNP context
     * @param objectType Object type for workflow
     * @return Error that the workflow is missing
     */
    private Single<Triple<WorkflowData, List<WorkflowUtils.WorkflowState>, String>> handleNoWfVersionFound(
            DnpContextRx context, String objectType) {
        String cacheKey = String.join(
                ":", context.headers().event().contextualOwner(), objectType);
        context.log().error("No workflow version found in cache for company/prometheus:object [{}]"
                        + " - Terminating message flow.", cacheKey);
        return Single.error(new NotFoundException("No workflow version found in cache for message flow: "
                + cacheKey));
    }

    /**
     * B2b has some technical limitations in terms of setting up their objects correctly, so TWR will specifically
     * facilitate these objects so they can be properly maintained through the lifecycle of a TWF.
     *
     * @param context     DNP Context
     * @param transaction Transaction to augment
     * @return augmented transaction
     */
    private Single<TLJsonObject> handleB2bPartnerInteractions(DnpContextRx context, TLJsonObject transaction) {
        if (!StringUtils.equals(TransactionProcessStatus.ACTIVE.value(), transaction
                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.TRANSACTION_DETAILS))) {
            context.log().debug("Attempting to populate b2b transaction partner");
            TLJsonObject b2bTransaction = transaction.getJsonObject(JsonAttributes.DATA)
                    .getJsonObject(B2B_TRANSACTION);
            String fkPartnerNetworkNodeId = transaction.getJsonObject(JsonAttributes.DATA)
                    .getString(PARTNER_NETWORK_NODE_ID);
            String senderNetworkNodeId = Objects.nonNull(b2bTransaction)
                    ? b2bTransaction.getString(SENDER_NETWORK_NODE_ID) : null;
            context.log().debug("B2b partner data: fkPartnerNetworkNodeId=[{}], senderNetworkNodeId=[{}]",
                    fkPartnerNetworkNodeId, senderNetworkNodeId);
            if (Objects.nonNull(b2bTransaction) && StringUtils.isEmpty(fkPartnerNetworkNodeId)
                    && !StringUtils.isEmpty(senderNetworkNodeId)) {
                return resolveCompanyOfSenderNetworkNodeId(context, senderNetworkNodeId)
                        .map(senderCompanyId -> {
                            if (!StringUtils.equals(context.headers().message().contextualOwner(),
                                    senderCompanyId)) {
                                context.log().debug("Setting fkPartnerNetworkNodeId on transaction (from b2b): {}",
                                        senderCompanyId);
                                transaction.getJsonObject(JsonAttributes.DATA).put(PARTNER_NETWORK_NODE_ID,
                                        senderCompanyId);
                            }
                            return transaction;
                        });
            } else if (StringUtils.isEmpty(fkPartnerNetworkNodeId)
                    && !Optional.ofNullable(context.headers().message().processNetworkMemberships())
                    .orElse(new TLCollectionImpl<>(new ArrayList<>())).isEmpty()
                    && !StringUtils.equals(context.headers().message().contextualOwner(),
                    context.headers().message().processNetworkMemberships().get(0)
                            .processNetworkOwnerNetworkNodeId())) {
                fkPartnerNetworkNodeId = context.headers().message().processNetworkMemberships().get(0)
                        .processNetworkOwnerNetworkNodeId();
                context.log().debug("Setting fkPartnerNetworkNodeId on transaction (from membership): {}",
                        fkPartnerNetworkNodeId);
                transaction.getJsonObject(JsonAttributes.DATA).put(PARTNER_NETWORK_NODE_ID, fkPartnerNetworkNodeId);
            }
        }
        return Single.just(transaction);
    }

    /**
     * Resolves the company of senderNetworkNodeId to compare to the contextual owner in regards to whether or not
     * the transaction is from a partner or a company or company location and setting fkPartnerNetworkNodeId on the
     * transaction accordingly.
     *
     * @param context DNP Context
     * @param senderNetworkNodeId networkNodeId on the B2B transaction to resolve
     * @return companyId that owns network node ID
     */
    private static Single<String> resolveCompanyOfSenderNetworkNodeId(
            DnpContextRx context, String senderNetworkNodeId) {
        return NetworkAdminClient.getNetworkNode(context, senderNetworkNodeId)
                .map(networkNode -> (StringUtils.isEmpty(networkNode.getData().getRootNetworkNodeId())
                        || StringUtils.equals(networkNode.getData().getRootNetworkNodeId(), networkNode.getId()))
                        ? senderNetworkNodeId
                        : networkNode.getData().getRootNetworkNodeId());
    }

    /**
     * Formats the response going out for transaction after a transition.
     *
     * @param context         DNP context
     * @param message         request message
     * @param serviceTypePair Where to send MF next
     * @return Response
     */
    private static Single<TLDeciderReturnV2> formatResponse(
            DnpContextRx context, SingleMessage<TLJsonObject> message, Pair<String, String> serviceTypePair,
            TLJsonObject transaction) {
        return Single.just(new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE))
                .flatMap(response -> {
                    if (StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId())) {
                        String id = WorldviewWorkflowHelper.convertGuidToS3Identifier(
                                transaction.getString(JsonAttributes.ID),
                                transaction.getString(JsonAttributes.SCHEMA_ID));
                        context.log().debug("formatResponse Transaction Id: "
                                + transaction.getString(JsonAttributes.ID));
                        id = WorldviewWorkflowHelper.getKeyRelativeFromTransaction(id);
                        ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper()).setTransactionObjectId(id);
                        context.log().debug("Adding Transaction reference {} to new transaction.", id);
                    }
                    context.log().debug("Where is MF going now? : {}=|={}",
                            serviceTypePair.getLeft(), serviceTypePair.getRight());
                    String messageProcessingId = message.getMessageProcessingId();
                    TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
                    deciderMessage.setMessageService(serviceTypePair.getLeft());
                    deciderMessage.setMessageType(serviceTypePair.getRight());
                    deciderMessage.setPayload(transaction);
                    deciderMessage.setMessageOptions(new MessageOptions()
                            .withMpfS3TagFile(new MPFS3TagFile()
                                    .withS3Key(WorldviewWorkflowHelper.buildKeyRelativeWithUuid(messageProcessingId,
                                            transaction.getString(JsonAttributes.ID), Boolean.FALSE))
                                    .withS3TypeEnum(S3TypeEnum.STATIC)
                                    .withShouldAppendTag(Boolean.TRUE)));
                    response.withRequest(deciderMessage);
                    return Single.just(response);
                })
                .doOnSuccess(response ->
                        context.log().debug("End processing for MF ID: {}", message.getMessageProcessingId()));
    }
}
