package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.MessageFlowProcessingException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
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

import io.micrometer.core.instrument.DistributionSummary;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.END_OF_WORKFLOW;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.INVALID_TRANSITION;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_FLOW_DEFAULT_PAUSE_TYPE;

/**
 * MessageFlow runtime layer
 * Created by jlamendola on 09Nov2022
 */
public class MessageFlowRuntimeTransitionHandlerV1 implements TLMessageFlowRuntimeHandlerRx
        <SingleMessage<? extends TLObject>> {

    private static final String PAUSE_ERROR = "0 or more than 1 condition evaluated true";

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

        TLMessageFlowState mfStatus = ((PayloadWrapperImpl<?>) message.getPayloadWrapper()).getMessageFlowState();
        return Objects.isNull(mfStatus) ? Single.error(new BadRequestException(
                "Message flow transition handler invoked with null MessageFlowState"))
                : transitionMessageFlow(context, mfStatus, message)
                        .flatMap(transitionAndUpdatedStatus -> {
                            context.log().debug(
                                    "MF Status after next states: {}", transitionAndUpdatedStatus.getRight());
                            ((PayloadWrapperImpl<?>) message.getPayloadWrapper())
                                    .updateMessageFlowState(transitionAndUpdatedStatus.getRight());
                            if (StringUtils.equals(END_OF_WORKFLOW,
                                    transitionAndUpdatedStatus.getRight().getCurrentBaseState())) {
                                return endOfWorkflow(context, message);
                            } else {
                                return continueWorkflow(context, message, transitionAndUpdatedStatus.getLeft());
                            }
                        })
                        .onErrorResumeNext(error -> error instanceof MessageFlowProcessingException
                                ? Single.just(Pair.of(PAUSE_ERROR, error.getMessage()))
                                : Single.error(error))
                        .flatMap(serviceTypePair ->
                                formatMessageFlowReturn(context, message, serviceTypePair, mfStatus));
    }

    /**
     * Transitions a message flow to the next state.
     *
     * @param context  DNP Context
     * @param mfStatus Current state information
     * @param message  message being processed
     * @return Updated state information
     */
    private Single<Pair<WorkflowData.Transition, TLMessageFlowState>> transitionMessageFlow(
            DnpContextRx context, TLMessageFlowState mfStatus, SingleMessage<? extends TLObject> message) {
        context.log().debug("MF Status after fetch: {}", mfStatus);
        return getWorkflowAndNextStates(context, mfStatus)
                .flatMap(workflowNextStatesPair -> {
                    if (workflowNextStatesPair.getRight().isEmpty()) {
                        context.log().debug("MF NO NEXT STATE WE'RE DONE");
                        mfStatus.setCurrentBaseState(END_OF_WORKFLOW);
                        return Single.just(Pair.of(null, mfStatus));
                    } else {
                        return Observable.fromIterable(workflowNextStatesPair.getRight())
                                .toMap(WorkflowUtils.WorkflowState::getBaseState, state ->
                                        workflowNextStatesPair.getRight().stream()
                                                .filter(nextState ->
                                                        StringUtils.equals(nextState.getBaseState(),
                                                                state.getBaseState()))
                                                .collect(Collectors.toList()))
                                .flatMap(updatedStateMap -> evaluateTransitionConditions(context, message, mfStatus,
                                        updatedStateMap)
                                        .flatMap(conditions -> evaluateSubTransitionConditions(context,
                                                workflowNextStatesPair, mfStatus, conditions, message, updatedStateMap))
                                        .flatMap(evaluatedConditions ->
                                                processWorkflow(context, mfStatus, workflowNextStatesPair,
                                                        evaluatedConditions)));
                    }
                });
    }

    /**
     * If processing for a subworkflow, creates the sub state transition conditions objects and evaluates them.
     *
     * @param context                   context
     * @param workflowNextStatesPair    Workflow and next states
     * @param mfStatus                  message flow status
     * @param conditions                list of evaluated base conditions
     * @param message                   message being processed
     * @param updatedStateMap           maps base states to all state transitions from that state
     * @return single list of successful conditions
     */
    private Single<List<CommonConditionV1>> evaluateSubTransitionConditions(DnpContextRx context,
                                        Pair<WorkflowData, List<WorkflowUtils.WorkflowState>> workflowNextStatesPair,
                                        TLMessageFlowState mfStatus, List<CommonConditionV1> conditions,
                                        SingleMessage<? extends TLObject> message,
                                        Map<String, List<WorkflowUtils.WorkflowState>> updatedStateMap) {
        if (Objects.nonNull(workflowNextStatesPair.getLeft().getSubWorkflow())
                && !StringUtils.equals(BEGIN_STATE,
                mfStatus.getCurrentBaseState())) {
            return createSubConditions(conditions, message, mfStatus,
                    updatedStateMap)
                    .flatMap(nextStateConditionList ->
                            0 == conditions.size()
                                    ? Single.just(conditions)
                                    : evaluateConditionSnippet(
                                    workflowNextStatesPair.getLeft(),
                                    nextStateConditionList,
                                    message, mfStatus, context));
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
     * @param mfStatus          message flow status
     * @param updatedStateMap   maps base states to all state transitions from that state
     * @return Single list of substate transition conditions
     */
    private Single<List<CommonConditionV1>> createSubConditions(
                                                    List<CommonConditionV1> conditions,
                                                    SingleMessage<? extends TLObject> message,
                                                    TLMessageFlowState mfStatus,
                                                    Map<String, List<WorkflowUtils.WorkflowState>> updatedStateMap) {
        return Observable.fromIterable(conditions)
                .map(condition -> updatedStateMap.get(
                                condition.getData().getToState().getBaseState())
                        .stream()
                        .map(nextState -> new CommonConditionV1()
                                .withId(message.getMessageProcessingId())
                                .withData(new Data()
                                        .withObjectType(mfStatus.getWorkflowObjectType())
                                        .withPayloadRef(Json.encode(message.getPayload()).get())
                                        .withFromState(new WorkflowState()
                                                .withBaseState(mfStatus.getCurrentBaseState())
                                                .withSubState(mfStatus.getCurrentSubState()))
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
     *
     * @param workflowData  - workflow data
     * @param conditions    - list of conditions
     * @param message       - message
     * @param mfStatus      - current message flow status
     * @param context       - context
     * @return List of successful condition snippets, or the list of conditions passed in if no subworkflow.
     */
    private Single<List<CommonConditionV1>> evaluateConditionSnippet(WorkflowData workflowData,
                                                                     List<CommonConditionV1> conditions,
                                                                     SingleMessage<? extends TLObject> message,
                                                                     TLMessageFlowState mfStatus,
                                                                     DnpContextRx context) {
        List<CommonConditionV1> successfulConditions = new ArrayList<>();
        if (Objects.nonNull(workflowData.getSubWorkflow())) {
            return Observable.fromIterable(conditions)
                    .flatMapCompletable(condition ->
                            invokeConditionSnippet(context, condition, message, mfStatus)
                                    .flatMapCompletable(success -> {
                                        if (success) {
                                            successfulConditions.add(condition);
                                        }
                                        return Completable.complete();
                                    }))
                    .andThen(Single.defer(() -> Single.just(successfulConditions)));
        } else {
            return Single.just(conditions);
        }
    }

    /**
     * Invokes the javascript condition snippet.
     *
     * @param context       - context
     * @param condition     - condition object
     * @param message       - message
     * @param mfStatus      - current message flow status
     * @return Single boolean
     */
    private Single<Boolean> invokeConditionSnippet(DnpContextRx context,
                                                   CommonConditionV1 condition,
                                                   SingleMessage<? extends TLObject> message,
                                                   TLMessageFlowState mfStatus) {
        return WorldviewWorkflowHelper.executeConditionJavaScript(
                        mfStatus.getWorkflowObjectType(),
                        condition.getData().getToState(),
                        new WorkflowState()
                                .withBaseState(mfStatus.getCurrentBaseState())
                                .withSubState(mfStatus.getCurrentSubState()),
                        condition,
                        context)
                .andThen(Single.just(true))
                .onErrorResumeNext(error -> {
                    context.metric().counter(CommonTransitionV1.class, "transitionErrorCount",
                            List.of(Pair.of("workflowType", GlobalConstants.WorkflowType.MESSAGE_FLOW.name()),
                                    Pair.of("workflowObjectType", mfStatus.getWorkflowObjectType()),
                                    Pair.of("error", WorldviewWorkflowHelper.getErrorType(error)))).increment();
                    return StringUtils.equals(INVALID_TRANSITION, error.getMessage())
                            ? Single.just(false) : Single.error(error);
                });
    }

    /**
     * If exactly 1 condition succeeded, process the transition. Otherwise, pause the message flow.
     *
     * @param context                DNP Context
     * @param mfStatus               Current state information
     * @param workflowNextStatesPair Workflow and next states
     * @param conditions             List of condition evaluations
     * @return Transition information and updated message flow state
     */
    private Single<Pair<WorkflowData.Transition, TLMessageFlowState>> processWorkflow(
            DnpContextRx context, TLMessageFlowState mfStatus,
            Pair<WorkflowData, List<WorkflowUtils.WorkflowState>> workflowNextStatesPair,
            List<CommonConditionV1> conditions) {
        context.log().debug("List of condition results: {}", conditions.toString());
        return 1 != conditions.size() ? pauseMessageFlow(context, mfStatus, workflowNextStatesPair, conditions)
                : performTransition(context, mfStatus, conditions.get(0))
                .flatMap(result -> findPerformedTransition(context, conditions.get(0), workflowNextStatesPair.getLeft(),
                        mfStatus));
    }

    /**
     * Log error for pause and return the pause fact info in the error message. Use error to terminate MF processing.
     *
     * @param context                DNP Context
     * @param mfStatus               Current state information
     * @param workflowNextStatesPair Has pause fact type
     * @param conditions             Next state info for log
     * @return Error to terminate MF
     */
    private Single<Pair<WorkflowData.Transition, TLMessageFlowState>> pauseMessageFlow(
            DnpContextRx context, TLMessageFlowState mfStatus,
            Pair<WorkflowData, List<WorkflowUtils.WorkflowState>> workflowNextStatesPair,
            List<CommonConditionV1> conditions) {
        List<Pair<String, String>> possibleNextStates = conditions.stream().map(condition -> Pair.of(
                condition.getData().getToState().getBaseState(), condition.getData().getToState().getSubState()))
                .collect(Collectors.toList());
        String pauseType = workflowNextStatesPair.getLeft().getPauseMessageFlowTypeFqn();
        if (StringUtils.isEmpty(pauseType)) {
            pauseType = MESSAGE_FLOW_DEFAULT_PAUSE_TYPE;
        }
        mfStatus.setPaused(true);
        context.log().error("Message flow paused for object type {}, current base/sub state: {}/{}, conditions "
                        + "evaluated true for {}. Publishing fact {}.",
                mfStatus.getWorkflowObjectType(), mfStatus.getCurrentBaseState(), mfStatus.getCurrentSubState(),
                possibleNextStates, pauseType);
        //Don't do the intelliJ suggestion, we want the word 'null' instead of a literal null for the metric.
        String subState = Optional.ofNullable(mfStatus.getCurrentSubState()).orElse("null");
        context.metric().counter(MessageFlowRuntimeTransitionHandlerV1.class, "PausedMessageFlowCounter",
                List.of(Pair.of("objectTypeFqn", mfStatus.getWorkflowObjectType()),
                        Pair.of("currentBaseState", mfStatus.getCurrentBaseState()),
                        Pair.of("currentSubState", subState),
                        Pair.of("nextPossibleStates", possibleNextStates.toString()),
                        Pair.of("pauseFact", pauseType))).increment();
        return Single.error(new MessageFlowProcessingException(pauseType));
    }

    /**
     * Take the transition that was made for the object and find the whole transition object in the workflow.
     *
     * @param context   context
     * @param condition From and To state
     * @param workflow  Whole workflow
     * @param mfStatus  message flow status
     * @return Transition object for the workflow
     */
    private Single<Pair<WorkflowData.Transition, TLMessageFlowState>> findPerformedTransition(
            DnpContextRx context, CommonConditionV1 condition, WorkflowData workflow,
            TLMessageFlowState mfStatus) {

        return findBaseStateTransition(context, condition, workflow)
                .flatMap(transition -> findSubStateTransition(condition, workflow, mfStatus, transition));
    }

    /**
     * Take the transition that was made for the object and try to find the whole substate transition
     * object in the sub workflow if it exists.
     *
     * @param condition           From and To state
     * @param workflow            Whole workflow
     * @param mfStatus            message flow status
     * @param baseStateTransition base state transition
     * @return Substate transition object if it exists. If not, returns the base transition that was passed in.
     */
    private Single<Pair<WorkflowData.Transition, TLMessageFlowState>> findSubStateTransition(
            CommonConditionV1 condition, WorkflowData workflow, TLMessageFlowState mfStatus,
            WorkflowData.Transition baseStateTransition) {
        if (!Objects.isNull(workflow.getSubWorkflow()) || Objects.isNull(baseStateTransition)) {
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
                        if (optionalCustomTransition.isPresent()) {
                            return Single.just(Pair.of(
                                    optionalCustomTransition.get()
                                            .withMessageTypeFqn(baseStateTransition.messageTypeFqn)
                                            .withMessageService(baseStateTransition.messageService),
                                    mfStatus.withMessageSentForBstpa(baseStateTransition.messageTypeFqn)
                                            .withExecutionCompleteForSstpa(
                                                    optionalCustomTransition.get().fromBaseState + ","
                                                            + optionalCustomTransition.get().fromSubState + ":"
                                                            + optionalCustomTransition.get().toBaseState + ","
                                                            + optionalCustomTransition.get().toSubState)));
                        } else {
                            return Single.just(Pair.of(baseStateTransition,
                                    mfStatus.withMessageSentForBstpa(baseStateTransition.messageTypeFqn)));
                        }
                    });
        } else {
            return Single.just(Pair.of(baseStateTransition,
                    mfStatus.withMessageSentForBstpa(baseStateTransition.messageTypeFqn)));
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
    private Single<WorkflowData.Transition> findBaseStateTransition(DnpContextRx context, CommonConditionV1 condition,
                                                                    WorkflowData workflow) {
        return Single.fromCallable(() -> workflow.getTransitions().stream().filter(transition ->
                                StringUtils.equals(condition.getData().getFromState().getBaseState(),
                                        transition.fromBaseState)
                                        && StringUtils.equals(
                                        condition.getData().getToState().getBaseState(), transition.toBaseState))
                        .findAny())
                .map(transition -> {
                    if (!transition.isPresent()) {
                        context.log().warn("No base state transition found. Checking for sub state transition");
                        return new WorkflowData.Transition();
                    } else {
                        return transition.get();
                    }
                });
    }

    /**
     * Gets the workflow information and the list of next states for the object.
     *
     * @param context  DNP context
     * @param mfStatus Current state information
     * @return Pair of the whole workflow and list of next states
     */
    private Single<Pair<WorkflowData, List<WorkflowUtils.WorkflowState>>> getWorkflowAndNextStates(
            DnpContextRx context, TLMessageFlowState mfStatus) {
        return WorldviewWorkflowHelper.getWorkflowTypeAndVersionAndOwner(
                        context, mfStatus.getWorkflowObjectType(), redisClient, false)
                .flatMap(typeAndVersion -> StringUtils.isEmpty(typeAndVersion.getLeft())
                        ? handleNoWfVersionFound(context, mfStatus)
                        : WorldviewWorkflowHelper.getWorkflowData(
                                        context, typeAndVersion.getLeft(), typeAndVersion.getMiddle(), redisClient)
                                .flatMap(workflow ->
                                        WorldviewWorkflowHelper.getNextStatesInWorkflow(
                                                context, typeAndVersion.getLeft(), mfStatus.getCurrentBaseState(),
                                                        mfStatus.getCurrentSubState(), workflow)
                                        .map(nextStates -> Pair.of(workflow, nextStates))));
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
            DnpContextRx context, TLMessageFlowState mfStatus, CommonConditionV1 condition) {
        mfStatus.setPaused(false);
        mfStatus.setCurrentBaseState(condition.getData().getToState().getBaseState());
        mfStatus.setCurrentSubState(condition.getData().getToState().getSubState());
        return WorldviewWorkflowHelper
                .startTransition(condition, context, redisClient, condition.getData().getObjectType(),
                        GlobalConstants.WorkflowType.MESSAGE_FLOW.name());
    }

    /**
     * For a list of possible next states, perform the interactive workflow condition flow on all of them.
     * The idea is one of these returns true, and that's the true next state. If 0 or more than 1 do, MF is paused.
     *
     * @param context    DNP Context
     * @param message    Object payload info
     * @param mfStatus   current state info
     * @param nextStates Map of base state name and list of next states with that base state
     * @return List of (hopefully 1) successfully condition
     */
    private Single<List<CommonConditionV1>> evaluateTransitionConditions(
            DnpContextRx context, SingleMessage<? extends TLObject> message, TLMessageFlowState mfStatus,
            Map<String, List<WorkflowUtils.WorkflowState>> nextStates) {
        List<CommonConditionV1> successConditions = new ArrayList<>();

        return Observable.fromIterable(nextStates.entrySet())
                .flatMapCompletable(nextState -> {
                    CommonConditionV1 condition = new CommonConditionV1();
                    return invokeConditionHandler(context, condition, message, mfStatus, nextState.getValue().get(0))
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
            TLMessageFlowState mfStatus, WorkflowUtils.WorkflowState nextState) {
        return Json.encode(message.getPayload()).toSingle()
                .map(payload -> condition.withId(message.getMessageProcessingId())
                        .withData(new Data()
                                .withObjectType(mfStatus.getWorkflowObjectType())
                                .withPayloadRef(payload)
                                .withFromState(new WorkflowState()
                                        .withBaseState(mfStatus.getCurrentBaseState())
                                        .withSubState(mfStatus.getCurrentSubState()))
                                .withToState(new WorkflowState()
                                        .withBaseState(nextState.getBaseState())
                                        .withSubState(nextState.getSubState()))))
                //The Begin transition has no conditions, and can only transition to 1 state.
                //The code needs to execute this far to populate the condition object for the transition handling.
                .flatMap(ign -> StringUtils.equals(BEGIN_STATE, mfStatus.getCurrentBaseState()) ? Single.just(true)
                        : WorldviewWorkflowHelper.sendConditionEvent(context, condition, redisClient)
                        .andThen(Single.just(true))
                        .onErrorResumeNext(error -> {
                            context.metric().counter(CommonTransitionV1.class, "transitionErrorCount",
                                    List.of(Pair.of("workflowType",
                                                    GlobalConstants.WorkflowType.MESSAGE_FLOW.name()),
                                            Pair.of("workflowObjectType", mfStatus.getWorkflowObjectType()),
                                            Pair.of("error", WorldviewWorkflowHelper.getErrorType(error)))).increment();
                            return StringUtils.equals(INVALID_TRANSITION, error.getMessage())
                                    ? Single.just(false) : Single.error(error);
                        }));
    }

    /**
     * Handles the error that a workflow wasn't found for a message flow that was triggered.
     *
     * @param context DNP context
     * @param mfStatus Message flow info
     * @return Error that the workflow is missing
     */
    private Single<Pair<WorkflowData, List<WorkflowUtils.WorkflowState>>> handleNoWfVersionFound(
            DnpContextRx context, TLMessageFlowState mfStatus) {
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
     * @param context    DNP context
     * @param message    Where to send the payload next
     * @param transition Transition that was performed
     * @return Pair of message service, message type
     */
    private Single<Pair<String, String>> continueWorkflow(
            DnpContextRx context, SingleMessage<? extends TLObject> message, WorkflowData.Transition transition) {
        context.log().debug("Message flow for {} is continuing...", message.getMessageProcessingId());
        if (StringUtils.isEmpty(transition.messageTypeFqn) || StringUtils.isEmpty(transition.messageService)
                || StringUtils.equals(MPF_MESSAGE_FLOW_MESSAGE_TYPE, transition.messageTypeFqn)) {
            return Single.just(
                    Pair.of(message.getPayloadWrapper().getMessageService(), MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE));
        } else {
            return Single.just(Pair.of(transition.messageService, transition.messageTypeFqn));
        }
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
    private static Single<TLDeciderReturnV2> formatMessageFlowReturn(
            DnpContextRx context, SingleMessage<? extends TLObject> message, Pair<String, String> serviceTypePair,
            TLMessageFlowState mfStatus) {
        return Single.just(new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE))
                .flatMap(response -> {
                    if (StringUtils.equals(PAUSE_ERROR, serviceTypePair.getLeft())) {
                        return buildPauseFact(context, message, serviceTypePair, mfStatus)
                                .map(response::withFact);
                    } else {
                        context.log().debug("Where is MF going now? : {}=|={}",
                                serviceTypePair.getLeft(), serviceTypePair.getRight());
                        //DECIDER_RESPONSE here to main handler to continue workflow or to send message to end workflow.
                        // If BSTPA is being invoked, check message type and update action to SEND_REQUEST accordingly.
                        TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
                        deciderMessage.setMessageService(serviceTypePair.getLeft());
                        deciderMessage.setMessageType(serviceTypePair.getRight());
                        deciderMessage.setPayload(message.getPayload());
                        response.withRequest(deciderMessage);
                        if (!StringUtils.equals(MPF_MESSAGE_FLOW_MESSAGE_RESPONSE_TYPE, serviceTypePair.getRight())) {
                            response.withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
                        }
                        return Single.just(response);
                    }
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
    private static Single<TLFactMessageV2> buildPauseFact(
            DnpContextRx context, SingleMessage<? extends TLObject> message, Pair<String, String> serviceTypePair,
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
}
