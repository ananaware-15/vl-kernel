package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.TransitionPostActionStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.InvalidTransitionConditionsException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.pojos.workflowmanager.pausedmessageflowv2.MessageFlowStatusTypeDefinition;
import com.tracelink.dnp.pojos.workflowmanager.pausedmessageflowv2.WorkflowManagerPausedMessageFlowV2;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.json.JsonAttributes;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

import io.reactivex.Observable;
import io.reactivex.Single;
import org.jetbrains.annotations.NotNull;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.INVALID_TRANSITION;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.MULTIPLE_STARTING_STATES;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.NO_DEFAULT_TRANSITIONS_NONE_PROVIDED;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;

/**
 * Transaction Workflow runtime layer (TWR) Transition handler (performs workflow transitions)
 * Created by jlamendola on 09Nov2022
 */
public class TransactionWorkflowRuntimeTransitionHandlerV1 implements TLTransactionWorkflowRuntimeHandlerRx
        <SingleMessage<TLJsonObject>> {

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
        return Single.just(message.getPayload())
                .flatMap(transaction -> {
                    transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                            .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE.value());
                    return transitionWorkflow(context, transaction, message)
                            .flatMap(value -> formatResponse(context, message,
                                    Pair.of(message.getPayloadWrapper().getMessageService(),
                                            MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE),
                                    transaction));
                });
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
        boolean useBeginState = StringUtils.isEmpty(message.getPayloadWrapper().getTransactionObjectId());
        return getWorkflowAndNextStates(context, transaction, useBeginState)
                .flatMap(workflowNextStatesOwner -> {
                    if (workflowNextStatesOwner.getMiddle().isEmpty()) {
                        if (StringUtils.isNotEmpty(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))) {
                            transaction.getJsonObject(JsonAttributes.DATA)
                                    .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                            TransitionPostActionStatus.PENDING.value());
                        }
                        if (StringUtils.isNotEmpty(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
                            transaction.getJsonObject(JsonAttributes.DATA)
                                    .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                            TransitionPostActionStatus.BTPA_COMPLETED.value());
                        }
                        context.log().debug("TWF NO NEXT STATE WE'RE DONE");
                        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.DONE);
                        removeTransactionNullOrEmptyFields(transaction);

                        return context.worldview().s3().updateModeledObject(S3TypeEnum.STATIC,
                                        message.getPayloadWrapper().getTransactionObjectId(), transaction)
                                .flatMap(response -> Single.just(Pair.of(null, transaction)));
                    } else if (useBeginState) {
                        String transactionObjectId = message.getPayloadWrapper().getTransactionObjectId();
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
        Optional<WorkflowUtils.WorkflowState> startingState = null;

        if (StringUtils.isEmpty(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))) {
            //There are multiple starting states and a state to transition to is not specified
            if (workflowNextStatesOwner.getMiddle().size() > 1) {
                List<WorkflowData.Transition> defaultTransition = workflowNextStatesOwner.getLeft()
                        .getTransitions().stream()
                            .filter(transition -> transition.isDefault)
                            .collect(Collectors.toList());
                if (defaultTransition.size() == 1) {
                    String defaultStartingState = defaultTransition.get(0).toBaseState;

                    startingState = workflowNextStatesOwner.getMiddle().stream()
                            .filter(nextStartingState ->
                                    StringUtils.equals(nextStartingState.getBaseState(), defaultStartingState))
                            .findAny();
                } else if (defaultTransition.size() == 0) {
                    context.log().debug("No default transitions and no state was specified");
                    return Single.error(new ValidationException(NO_DEFAULT_TRANSITIONS_NONE_PROVIDED));
                } else {
                    //error on multiple default transitions. Shouldn't be possible, but just in case.
                    context.log().debug("Multiple default starting states found: " + defaultTransition);
                    return Single.error(new ValidationException(MULTIPLE_STARTING_STATES));
                }
            } else {
                //Only one next state
                startingState = Optional.of(new WorkflowUtils.WorkflowState(
                        workflowNextStatesOwner.getMiddle().get(0).getBaseState(),
                        workflowNextStatesOwner.getMiddle().get(0).getBaseStateDisplayName(),
                        workflowNextStatesOwner.getMiddle().get(0).getSubState(),
                        workflowNextStatesOwner.getMiddle().get(0).getSubStateDisplayName()));
            }
        } else {
            startingState = workflowNextStatesOwner.getMiddle().stream()
                    .filter(possibleNextState -> StringUtils.equals(
                            transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                            possibleNextState.getBaseState())
                            && !WorldviewWorkflowHelper.isSubStateChanged(
                            transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                            possibleNextState.getSubState())).findAny();
        }

        if (startingState.isEmpty()) {
            return Single.error(new ValidationException(INVALID_TRANSITION));
        }
        CommonConditionV1 condition = new CommonConditionV1().withData(new Data()
                        .withToState(new WorkflowState()
                                .withBaseState(startingState.get().getBaseState())
                                .withSubState(startingState.get().getSubState()))
                        .withFromState(new WorkflowState().withBaseState(BEGIN_STATE))
                        .withObjectType(transaction.getString(JsonAttributes.OBJECT_TYPE))
                        .withPayloadRef(transaction.toString()))
                .withAdditionalProperty(ROUTE_OWNER_ID, workflowNextStatesOwner.getRight());
        return processWorkflow(context, transaction, workflowNextStatesOwner.getLeft(),
                List.of(condition), true, transactionObjectId);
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
                            invokeConditionSnippet(context, condition, transaction)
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
     * @param context       - context
     * @param condition     - condition object
     * @param transaction   - transaction details
     * @return Single boolean
     */
    private Single<Boolean> invokeConditionSnippet(
            DnpContextRx context, CommonConditionV1 condition, TLJsonObject transaction) {
        return WorldviewWorkflowHelper.executeConditionJavaScript(
                        transaction.getString(JsonAttributes.OBJECT_TYPE),
                        condition.getData().getToState(),
                        new WorkflowState()
                                .withBaseState(transaction.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(transaction.getString(JsonAttributes.WORKFLOW_SUB_STATE)),
                        condition,
                        context)
                .andThen(Single.defer(() -> Single.just(true)))
                .onErrorResumeNext(error -> {
                    context.metric().counter(CommonTransitionV1.class, "transitionErrorCount",
                            List.of(Pair.of("workflowType", GlobalConstants.WorkflowType.MESSAGE_FLOW.name()),
                                    Pair.of("workflowObjectType", transaction.getString(JsonAttributes.OBJECT_TYPE)),
                                    Pair.of("error", WorldviewWorkflowHelper.getErrorType(error)))).increment();
                    return StringUtils.equals(INVALID_TRANSITION, error.getMessage())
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
        return 1 != conditions.size() ? failTransactionWorkflow(context, transaction, transactionObjectId)
                : findPerformedTransition(context, conditions.get(0), workflow, transaction)
                        .flatMap(result -> performTransition(context, transaction, conditions.get(0), isBeginTransition)
                                .map(ign -> result));
    }

    /**
     * Log error for pause and return the pause fact info in the error message. Use error to terminate MF processing.
     *
     * @param context                DNP Context
     * @param transaction            Current state information
     * @return Error to terminate MF
     */
    private Single<Pair<WorkflowData.Transition, TLJsonObject>> failTransactionWorkflow(
            DnpContextRx context, TLJsonObject transaction, String transactionObjectId) {
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ERROR);
        JsonObject elasticSearchJson = getElasticSearchJson(context, transaction);

        return context.worldview().s3().updateModeledObject(S3TypeEnum.STATIC, transactionObjectId, transaction)
                .flatMap(ignored -> context.worldview().elasticsearch().index(ESIndexTypeEnum.MUTABLE,
                        List.of(elasticSearchJson.toString()), ESApiVersionEnum.V2))
                .flatMap(ignored -> Single.error(new InvalidTransitionConditionsException("Zero or More than 1"
                        + " Conditional Handlers returned True")));
    }

    /**
     * Take the transition that was made for the object and find the whole transition object in the workflow.
     *
     * @param context   context
     * @param condition From and To state
     * @param workflow  Whole workflow
     * @param transaction  Transaction details
     * @return Transition object for the workflow
     */
    private Single<Pair<WorkflowData.Transition, TLJsonObject>> findPerformedTransition(
            DnpContextRx context, CommonConditionV1 condition, WorkflowData workflow,
            TLJsonObject transaction) {
        return findBaseStateTransition(context, condition, workflow)
                .flatMap(transition -> findSubStateTransition(condition, workflow, transaction, transition));
    }

    /**
     * Take the transition that was made for the object and try to find the whole substate transition
     * object in the sub workflow if it exists.
     * If a Base transition post action (BTPA) exists, populate it on the Transaction so
     * the main handler can send that request after this handler returns a response to it.
     *
     * @param condition           From and To state
     * @param workflow            Whole workflow
     * @param transaction         current state information
     * @param baseStateTransition base state transition
     * @return Substate transition object if it exists. If not, returns the base transition that was passed in.
     */
    private Single<Pair<WorkflowData.Transition, TLJsonObject>> findSubStateTransition(
            CommonConditionV1 condition, WorkflowData workflow, TLJsonObject transaction,
            WorkflowData.Transition baseStateTransition) {
        if (Objects.nonNull(workflow.getSubWorkflow()) || Objects.isNull(baseStateTransition)) {
            return Single.fromCallable(() -> workflow.getSubWorkflow().getCustomTransitions().stream()
                            .filter(substateTransition ->
                                    StringUtils.equals(condition.getData().getFromState().getBaseState(),
                                            substateTransition.fromBaseState)
                                            && StringUtils.equals(
                                            condition.getData().getToState().getBaseState(),
                                            substateTransition.toBaseState)
                                            && StringUtils.equals(
                                            condition.getData().getFromState().getSubState(),
                                            substateTransition.fromSubState)
                                            && StringUtils.equals(
                                            condition.getData().getToState().getSubState(),
                                            substateTransition.toSubState))
                            .findAny())
                    .flatMap(optionalCustomTransition -> {
                        transaction.getJsonObject(JsonAttributes.DATA)
                                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                        TransitionPostActionStatus.PENDING.value());
                        String btpa = getMessageSentForBstpaString(
                                baseStateTransition.messageService, baseStateTransition.messageTypeFqn);

                        if (StringUtils.isEmpty(btpa)) {
                            transaction.getJsonObject(JsonAttributes.DATA)
                                    .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                            TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value());
                        } else {
                            transaction.getJsonObject(JsonAttributes.DATA)
                                    .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                            TransitionPostActionStatus.PENDING.value());
                        }

                        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                .put(JsonAttributes.BASE_TRANSITION_POST_ACTION, btpa);
                        if (optionalCustomTransition.isPresent()) {
                            //TODO TL-37219 Update tpa status to CTPA_COMPLETED
                            String ctpa = optionalCustomTransition.get().fromBaseState + ","
                                    + optionalCustomTransition.get().fromSubState + ":"
                                    + optionalCustomTransition.get().toBaseState + ","
                                    + optionalCustomTransition.get().toSubState;
                            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                    .put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION, ctpa);
                            return Single.just(Pair.of(
                                    optionalCustomTransition.get()
                                            .withMessageTypeFqn(baseStateTransition.messageTypeFqn)
                                            .withMessageService(baseStateTransition.messageService), transaction));
                        } else {
                            return Single.just(Pair.of(baseStateTransition, transaction));
                        }
                    });
        } else {
            String btpa = getMessageSentForBstpaString(
                    baseStateTransition.messageService, baseStateTransition.messageTypeFqn);
            if (StringUtils.isEmpty(btpa)) {
                transaction.getJsonObject(JsonAttributes.DATA)
                        .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value());
            } else {
                transaction.getJsonObject(JsonAttributes.DATA)
                        .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                TransitionPostActionStatus.PENDING.value());
            }
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .put(JsonAttributes.BASE_TRANSITION_POST_ACTION, btpa);
            return Single.just(Pair.of(baseStateTransition, transaction));
        }
    }


    /**
     * Take the transition that was made for the object and find the whole transition object in the base workflow.
     *
     * @param context   context
     * @param condition From and To state
     * @param workflow  Whole workflow
     * @return Single transition object. Returns a new object if a matching one was not found.
     */
    private Single<WorkflowData.Transition> findBaseStateTransition(
            DnpContextRx context, CommonConditionV1 condition, WorkflowData workflow) {
        return Single.fromCallable(() -> workflow.getTransitions().stream().filter(transition ->
                                StringUtils.equals(condition.getData().getFromState().getBaseState(),
                                        transition.fromBaseState)
                                        && StringUtils.equals(
                                        condition.getData().getToState().getBaseState(), transition.toBaseState))
                        .findAny())
                .map(transition -> {
                    if (transition.isEmpty()) {
                        context.log().debug("No base state transition found. Checking for sub state transition");
                        return new WorkflowData.Transition();
                    } else {
                        return transition.get();
                    }
                });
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
    private Single<PutObjectResponse> performTransition(
            DnpContextRx context, TLJsonObject transaction, CommonConditionV1 condition, boolean isBeginTransition) {
        transaction.put(JsonAttributes.WORKFLOW_BASE_STATE, condition.getData().getToState().getBaseState());
        transaction.put(JsonAttributes.WORKFLOW_SUB_STATE, condition.getData().getToState().getSubState());
        if (StringUtils.isEmpty(transaction.getString(JsonAttributes.ID))) {
            transaction.put(JsonAttributes.ID, UUID.randomUUID().toString());
        }
        String keyRelative = WorldviewWorkflowHelper.buildTransactionObjectKeyRelative(
                transaction.getString(JsonAttributes.ID), transaction.getString(JsonAttributes.SCHEMA_ID));
        removeTransactionNullOrEmptyFields(transaction);
        return Single.just(isBeginTransition)
                .flatMap(isBegin -> {
                    context.log().debug("Writing transaction workflow to " + keyRelative);
                    return isBegin
                            ? context.worldview().s3().putModeledObject(S3TypeEnum.STATIC, keyRelative, transaction)
                            : context.worldview().s3().updateModeledObject(S3TypeEnum.STATIC, keyRelative, transaction);
                })
                .flatMap(putResponse -> {
                    JsonObject elasticSearchJson = getElasticSearchJson(context, transaction);
                    return context.worldview().elasticsearch().index(ESIndexTypeEnum.MUTABLE,
                                    List.of(elasticSearchJson.toString()), ESApiVersionEnum.V2)
                            .map(bulkResponse -> putResponse);
                });
    }

    /**
     *
     * Moves data from a transaction JsonObject to a new JsonObject suitable for Elasticsearch indexing.
     * This method removes the 'data' attribute from the transaction JsonObject and puts it under
     * the schema ID as a nested object.
     *
     * @param context       DNP Context
     * @param transaction   Status to update
     * @return Transformed Json Object to be stored to ES
     */
    private JsonObject getElasticSearchJson(DnpContextRx context, TLJsonObject transaction) {
        JsonObject elasticSearchJson = transaction.copy();
        JsonObject data = transaction.getJsonObject(JsonAttributes.DATA);
        elasticSearchJson.remove(JsonAttributes.DATA);
        elasticSearchJson.put(transaction.getString(JsonAttributes.SCHEMA_ID), data);
        context.log().debug("Upserting transaction workflow index to ES: " + elasticSearchJson);
        return elasticSearchJson;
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
                            return StringUtils.equals(INVALID_TRANSITION, error.getMessage())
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
                        String id = WorldviewWorkflowHelper.buildTransactionObjectKeyRelative(
                                transaction.getString(JsonAttributes.ID),
                                transaction.getString(JsonAttributes.SCHEMA_ID));
                        ((PayloadWrapperImpl<TLJsonObject>) message.getPayloadWrapper()).setTransactionObjectId(id);
                        context.log().debug("Adding Transaction reference {} to new transaction.", id);
                    }
                    context.log().debug("Where is MF going now? : {}=|={}",
                            serviceTypePair.getLeft(), serviceTypePair.getRight());
                    TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
                    deciderMessage.setMessageService(serviceTypePair.getLeft());
                    deciderMessage.setMessageType(serviceTypePair.getRight());
                    deciderMessage.setPayload(transaction);
                    response.withRequest(deciderMessage);
                    return Single.just(response);
                })
                .doOnSuccess(response ->
                        context.log().debug("End processing for MF ID: {}", message.getMessageProcessingId()));
    }

    /**
     * Constructs a pause fact from all of the message flow data and correct message type.
     *
     * @param context         DNP Context
     * @param message         Contains S3 Key
     * @param serviceTypePair Destination for fact
     * @param mfStatus        Message flow state information
     * @return Fact to publish
     */
    //TODO TL-30222 rework pause
    private static Single<TLFactMessageV2> buildPauseFact(
            DnpContextRx context, SingleMessage<TLJsonObject> message, Pair<String, String> serviceTypePair,
            TLMessageFlowState mfStatus) {
        String pauseType = serviceTypePair.getRight();
        context.log().debug("MessageFlow paused and publishing fact: {}", pauseType);
        return Json.encode(message.getPayload()).toSingle()
                .map(payload -> new WorkflowManagerPausedMessageFlowV2()
                        .withData(new com.tracelink.dnp.pojos.workflowmanager.pausedmessageflowv2.Data()
                                .withPayload(payload)
                                .withMessageProcessingIdentifier(message.getMessageProcessingId())
                                .withMessageOwnerIdentifier(context.headers().event().ownerId())
                                .withOriginalPublishedDate(MPFS3Helper.getDateFromEpochTime(
                                        message.getPayloadWrapper().getMessageProcessingStartedTime()))
                                .withIsAbandoned(false)
                                .withFlowPausedTimestamp(Instant.now().toEpochMilli())
                                .withMessageFlowStatus(new MessageFlowStatusTypeDefinition()
                                        .withCurrentBaseState(mfStatus.getCurrentBaseState())
                                        .withCurrentSubState(mfStatus.getCurrentSubState())
                                        .withMessageTypeSentForBaseStateTransitionPostAction(
                                                mfStatus.getMessageSentForBstpa())
                                        .withExecutionCompleteForSubStateTransitionPostAction(
                                                mfStatus.getExecutionCompleteForSstpa())
                                        .withObjectTypeFullyQualifiedName(mfStatus.getWorkflowObjectType()))))
                .map(pausePayload -> new TLFactMessageV2()
                        .withMessageType(pauseType)
                        .withPayload(pausePayload));
    }

    /**
     * Standardizes the construction of the string populated for messageSentForBstpa.
     *
     * @param messageService MessageService to send to
     * @param messageType MessageType to send to
     * @return messageService|messageType, can be null
     */
    private String getMessageSentForBstpaString(String messageService, String messageType) {
        return (StringUtils.isNotEmpty(messageService) && StringUtils.isNotEmpty(messageType)
                && !StringUtils.equals(MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, messageType))
                ? String.join("|", messageService, messageType)
                : null;
    }
}
