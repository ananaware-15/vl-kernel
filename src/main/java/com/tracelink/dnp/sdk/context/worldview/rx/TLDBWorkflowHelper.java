/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.pojos.workflowmanager.actiontransitionmessagev1.WorkflowManagerActionTransitionMessageV1;
import com.tracelink.dnp.pojos.workflowmanager.getnextworkflowstatetransitionsresponsev1.NextTransition;
import com.tracelink.dnp.pojos.workflowmanager.getnextworkflowstatetransitionsresponsev1.WorkflowManagerGetNextWorkflowStateTransitionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.getnextworkflowstatetransitionsv2.GetNextWorkflowStateTransitionRequestData;
import com.tracelink.dnp.pojos.workflowmanager.getnextworkflowstatetransitionsv2.WorkflowManagerGetNextWorkflowStateTransitionsV2;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev0.WorkflowManagerGetTransitionActionsResponseV0;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv0.ActionGetTransitionActionsRequestData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv0.WorkflowManagerGetTransitionActionsV0;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.WorkflowManagerGetTransitionConditionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsv1.GetTransitionConditionsData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsv1.TransitionFromStateTypeDefinition;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsv1.TransitionToStateTypeDefinition;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsv1.WorkflowManagerGetTransitionConditionsV1;
import com.tracelink.dnp.pojos.workflowmanager.readworkflowversionresponsev1.Transition;
import com.tracelink.dnp.pojos.workflowmanager.readworkflowversionresponsev1.WorkflowManagerReadWorkflowVersionResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.readworkflowversionv1.WorkflowManagerReadWorkflowVersionV1;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.json.JsonAttributes;

import org.apache.commons.lang3.tuple.Pair;
import org.jetbrains.annotations.NotNull;

import java.time.Instant;
import java.util.Optional;
import java.util.stream.Collectors;

import io.reactivex.Completable;
import io.reactivex.Single;
import software.amazon.awssdk.utils.StringUtils;

public class TLDBWorkflowHelper {
    private static final String KEY = "id";
    private static final String SCHEMA_ID = "schemaId";
    private static final String SCHEMA_CONNECTOR = "#";
    private static final String TRANSITION_MESSAGE = "workflow-manager:workflow-transition:v1";
    private static final String DOCUMENT_NOT_FOUND = "Document not found: ";
    private static final String KEY_NOT_FOUND = "Key not found";
    private static final String BEGIN_STATE = "Begin";
    private static final String READ_WORKFLOW_EVENT = "workflow-manager:read-workflow-version:v1";
    private static final String WORKFLOW_MANAGER_APP_NAME = "workflow-manager";
    private static final String GET_NEXT_STATE = "workflow-manager:get-next-workflow-state-transitions:v2";
    private static final String NO_WORKFLOW_VERSION_FOUND_IN_CACHE = "No Workflow Version found in cache";
    private static final String GET_CONDITION_JS = "workflow-manager:get-transition-conditions:v1";
    private static final String GET_TRANSITION_JS = "workflow-manager:get-transition-actions:v0";


    /**
     * Determine if workflows needs to be processed, and handle the conditions if applicable.
     *
     * @param json           new object payload
     * @param context        write context
     * @param bypassWorkflow true if workflows should be skipped
     * @param condition      Condition request to be populated
     * @param tldb           Database for existing object read
     * @return completes if the transition is valid or no workflow is applicable.
     */
    public static Completable processWorkflow(String json, DnpContextRx context, boolean bypassWorkflow,
                                                  CommonConditionV1 condition, TLDBClientRxImpl tldb) {
        context.log().debug("Are we bypassing workflow: " + bypassWorkflow);
        return (bypassWorkflow ? Completable.complete() : handleWorkflowConditions(json, context, condition, tldb));
    }

    /**
     * Triggers workflow pre condition handler.
     *
     * @param json      string representation of the object.
     * @param context   context
     * @param condition Condition request to be populated
     * @param tldb      Database for existing object read
     * @return Completable indicating if the transition is valid
     */
    private static Completable handleWorkflowConditions(String json, DnpContextRx context,
                                                            CommonConditionV1 condition, TLDBClientRxImpl tldb) {
        return JsonObject.fromJson(json)
                .toSingle()
                .flatMapCompletable(newObject -> {
                    Completable result = Completable.complete();
                    if (newObject.containsKey(JsonAttributes.WORKFLOW_BASE_STATE)) {
                        result = isValidTransition(json, context, newObject, condition, tldb);
                    }
                    return result;
                });
    }

    /**
     * Checks if the transition for an object is valid.
     *
     * @param json      string representation of the object.
     * @param dnpContextRx   write context
     * @param newObject json representation of the object.
     * @param condition Condition request to be populated
     * @param tldb      Database for existing object read
     * @return Completable indicating if the transition is valid
     */
    protected static Completable isValidTransition(String json, DnpContextRx dnpContextRx, JsonObject newObject,
                                                 CommonConditionV1 condition, TLDBClientRxImpl tldb) {
        ReadContext readContext = ReadContext.builder().build();
        return tldb.readObject(getPrimaryKey(newObject), readContext)
                .flatMap(jsonString -> {
                    String existingJson = jsonString;
                    if (jsonString.contains(DOCUMENT_NOT_FOUND)) {
                        existingJson = getBeginStateJson();
                    }
                    return JsonObject.fromJson(existingJson).toSingle();
                })
                .flatMapCompletable(existingObject -> {
                    Completable result = Completable.complete();
                    if (!newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE)
                            .equals(existingObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                            || isSubStateChanged(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                            existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
                        result = validateTransition(dnpContextRx, newObject, existingObject)
                                .andThen(Completable.defer(() ->
                                        invokeConditionHandler(json, dnpContextRx, newObject, existingObject, condition)
                                            .andThen(executeConditionJavaScript(newObject, existingObject,
                                                dnpContextRx))));
                    }
                    return result;
                });
    }

    private static boolean isSubStateChanged(String newSubState, String existingSubState) {
        return existingSubState == null
            ? newSubState != null
            : newSubState == null || !StringUtils.equals(newSubState, existingSubState);
    }

    private static Completable validateTransition(DnpContextRx dnpContextRx, JsonObject newObject,
                                                  JsonObject existingObject) {
        return getNextStateInWorkflow(dnpContextRx, createGetNextStateRequest(existingObject))
                .map(response -> response.getData().getTransitions().stream()
                        .filter(transition ->
                            StringUtils.equals(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                transition.getBaseState()) && !isSubStateChanged(newObject
                                    .getString(JsonAttributes.WORKFLOW_SUB_STATE), transition.getSubState())
                        ).findAny()).flatMapCompletable(matchingTransition -> {
                            if (matchingTransition.isPresent()) {
                                return Completable.complete();
                            } else {
                                return Completable.error(new ValidationException("Invalid Transition"));
                            }
                        });
    }

    private static Single<WorkflowManagerReadWorkflowVersionResponseV1> getWorkflowVersionResponse(
                                                                                                DnpContextRx context,
                                                                                                JsonObject newObject) {
        WorkflowManagerReadWorkflowVersionV1 request = new WorkflowManagerReadWorkflowVersionV1()
                .withData(new com.tracelink.dnp.pojos.workflowmanager.readworkflowversionv1.Data()
                        .withObjectType(getObjectTypeFromHeader(newObject))
                        .withOwnerId(context.headers().event().ownerId()));
        context.log().info("Workflow TLDBClientRxImpl Initializing workflow state for new object");
        //TODO Cache response to prevent strain on subsequent inserts
        return context.transport().events()
                .send(READ_WORKFLOW_EVENT, WORKFLOW_MANAGER_APP_NAME,
                        request, WorkflowManagerReadWorkflowVersionResponseV1.class)
                .onErrorResumeNext(ex -> {
                    context.log().error("Unable to retrieve workflow for object: "
                            + newObject.getString(JsonAttributes.OBJECT_TYPE), ex);
                    return Single.just(new WorkflowManagerReadWorkflowVersionResponseV1());
                });

    }

    /**
     * Invokes the condition handler to validate transition.
     *
     * @param json           string representation of the object.
     * @param context        write context
     * @param newObject      json representation of the object
     * @param existingObject pair of existing base and sub states.
     * @param condition      Condition request to be populated (must not be null)
     * @return Completable indicating if the transition is valid
     */
    private static Completable invokeConditionHandler(String json, DnpContextRx context,
                                                      JsonObject newObject,
                                                      JsonObject existingObject,
                                                      CommonConditionV1 condition) {
        //The information in this request will be necessary for the transition to avoid repeating another read and
        //comparison validation later, so it is assigned to the variable passed in by 'saveOne' and 'insertOne'.
        condition.withId(newObject.getString(KEY))
                .withData(new Data()
                        .withObjectType(newObject.getString(JsonAttributes.OBJECT_TYPE))
                        .withPayloadRef(json)
                        .withToState(new WorkflowState()
                                .withBaseState(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                        .withFromState(new WorkflowState()
                                .withBaseState(existingObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))));
        Single<Boolean> result = Single.just(true);
        if (!condition.getData().getFromState().getBaseState()
                .equals(condition.getData().getToState().getBaseState())) {
            context.log().debug("Workflow TLDBClientRxImpl invoking the condition handler");
            result = context.transport().events().sendCondition(condition)
                    .map(response -> ((CommonConditionResponseV1)response).getData().getIsConditionSuccess());
        }
        return result.flatMapCompletable(res ->
                res.booleanValue() ? Completable.complete() :
                        Completable.error(new ValidationException("Invalid transition"))
        );
    }

    /**
     * If an object successfully saves a state change, trigger the transition aspect of workflow.
     *
     * @param result         new object payload
     * @param context        write context
     * @param bypassWorkflow true if workflows should be skipped
     * @param condition      Condition request to be populated
     * @return Status of the transition and write result
     */
    public static Single<Pair<Boolean, WriteResult>> processTransition(CommonConditionV1 condition,
                                                                       boolean bypassWorkflow,
                                                                       DnpContextRx context, WriteResult result) {
        return !shouldProcessTransition(condition, bypassWorkflow) ? Single.just(Pair.of(true, result))
                : startTransition(condition, context, result);
    }

    /**
     * Publishes the transition message and then invokes the transition handler
     *
     * @param condition Condition request to be populated
     * @param context   write context
     * @param result    new object payload
     * @return Status of the transition and write result
     */
    private static Single<Pair<Boolean, WriteResult>> startTransition(CommonConditionV1 condition,
                                                                      DnpContextRx context,
                                                                      WriteResult result) {
        return invokeTransitionMessage(condition, context)
                .andThen(executeTransitionActionJavaScript(condition, context))
                .andThen(invokeTransitionHandler(condition, context, result));
    }

    /**
     * Publish the transition message notification to the transition topic
     *
     * @param context   write context
     * @param condition Condition request to be populated
     * @return Completable Status of publishing the transition
     */
    private static Completable invokeTransitionMessage(CommonConditionV1 condition, DnpContextRx context) {
        WorkflowManagerActionTransitionMessageV1 transitionMessage = new WorkflowManagerActionTransitionMessageV1()
                .withData(new com.tracelink.dnp.pojos.workflowmanager.actiontransitionmessagev1.Data()
                        .withTransitionDateTimeMillis(Instant.now().toEpochMilli())
                        .withObjectType(condition.getData().getObjectType())
                        .withTransitionPayload(condition.getData().getPayloadRef())
                        .withTransitionFromState(new com.tracelink.dnp.pojos.workflowmanager
                                .actiontransitionmessagev1.TransitionFromStateTypeDefinition()
                                .withBaseStateName(condition.getData().getFromState().getBaseState()))
                        .withTransitionToState(new com.tracelink.dnp.pojos.workflowmanager
                                .actiontransitionmessagev1.TransitionToStateTypeDefinition()
                                .withBaseStateName(condition.getData().getToState().getBaseState())));
        if (StringUtils.isNotBlank(condition.getData().getFromState().getSubState())) {
            transitionMessage.getData().getTransitionFromState()
                .setSubStateName(condition.getData().getFromState().getSubState());
        }
        if (StringUtils.isNotBlank(condition.getData().getToState().getSubState())) {
            transitionMessage.getData().getTransitionToState()
                .setSubStateName(condition.getData().getToState().getSubState());
        }

        context.log().info("Workflow TLDBClientRxImpl invoking the transition message notification");
        return context.transport().messages().publishFact(TRANSITION_MESSAGE, transitionMessage);
    }


    /**
     * Sent event to CommonTransitionEventHandler to delegate the transition.
     *
     * @param result    new object payload
     * @param context   write context
     * @param condition Condition request to be populated
     * @return Status of the transition and write result
     */
    private static Single<Pair<Boolean, WriteResult>> invokeTransitionHandler(CommonConditionV1 condition,
                                                                              DnpContextRx context,
                                                                              WriteResult result) {
        CommonTransitionV1 transition = new CommonTransitionV1()
                .withId(condition.getId())
                .withData(new com.tracelink.dnp.pojos.common.transitionv1.Data()
                        .withObjectType(condition.getData().getObjectType())
                        .withPayloadRef(condition.getData().getPayloadRef())
                        .withFromState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState()
                                .withBaseState(condition.getData().getFromState().getBaseState()))
                        .withToState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState()
                                .withBaseState(condition.getData().getToState().getBaseState())));
        if (StringUtils.isNotBlank(condition.getData().getFromState().getSubState())) {
            transition.getData().getFromState()
                .setSubState(condition.getData().getFromState().getSubState());
        }
        if (StringUtils.isNotBlank(condition.getData().getToState().getSubState())) {
            transition.getData().getToState()
                .setSubState(condition.getData().getToState().getSubState());
        }
        context.log().debug("Workflow TLDBClientRxImpl invoking the transition handler");
        return context.transport().events().sendTransition(transition)
                .flatMap(response -> {
                    if (((CommonTransitionResponseV1)response).getData().getIsTransitionSuccess()) {
                        return Single.just(Pair.of(true, result));
                    } else {
                        return Single.error(new ValidationException("TLDB Write succeeded, but transition failed."));
                    }
                });
    }

    /**
     * Check if a transition should be processed for this event.
     *
     * @param condition      populated event signifies transition, blank event signifies ignore transition.
     * @param bypassWorkflow true to ignore workflow operations
     * @return true if transition should not be triggered.
     */
    private static boolean shouldProcessTransition(CommonConditionV1 condition, boolean bypassWorkflow) {
        return !bypassWorkflow && !StringUtils.isEmpty(condition.getData().getToState().getBaseState())
                && !condition.getData().getFromState().equals(condition.getData().getToState());
    }

    /**
     * If an object is being inserted for the first time, its initial workflow state must be populated.
     * Will be skipped if the user passed in the flag to bypass workflow.
     *
     * @param json           object being saved
     * @param context        Context for making requests
     * @param bypassWorkflow true if workflow operations should be bypassed
     * @param condition      populated with information used for a transition
     * @return True if validation for begin state passed
     */
    public static Single<String> beginTransition(String json,
                                                  DnpContextRx context, boolean bypassWorkflow,
                                                  CommonConditionV1 condition) {
        context.log().debug("Are we bypassing workflow: " + bypassWorkflow);
        return bypassWorkflow ? Single.just(json) : handleBeginTransition(json, context, condition);
    }

    /**
     * Call workflow manager to get the workflow information and populate the initial state.
     *
     * @param json      object being saved
     * @param context   Context for making requests
     * @param condition populated with information used for a transition
     * @return Updated json body with transition
     */
    private static Single<String> handleBeginTransition(String json, DnpContextRx context,
                                                        CommonConditionV1 condition) {
        return JsonObject.fromJson(json).toSingle()
                .flatMap(newObject -> populateFirstTransition(json, newObject, context, condition));
    }

    /**
     * Populate transition information from the Begin state, save the first state on the object.
     *
     * @param json object being saved
     * @param newObject object being saved
     * @param context   Context for making requests
     * @param condition populated with information used for a transition
     * @return updated Json string with the first state
     */
    private static Single<String> populateFirstTransition(String json,
                                                          JsonObject newObject,
                                                          DnpContextRx context,
                                                          CommonConditionV1 condition) {
        return getFirstStateInWorkflow(context, json, newObject, condition)
                .flatMap(response -> {
                    if (response.getData() != null) {
                        NextTransition transition = response.getData().getTransitions().get(0);
                        context.log().debug("NextStateBaseState: " + transition.getBaseState());
                        context.log().debug("NextStateSubState: " + transition.getSubState());
                        //TODO: Test to make sure substate is null for base workflow
                        if (StringUtils.isEmpty(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                || (StringUtils.equals(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                transition.getBaseState())
                                && !isSubStateChanged(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                                transition.getSubState()))) {
                            condition.getData().getToState().setBaseState(transition.getBaseState());
                            condition.getData().getToState().setSubState(transition.getSubState());
                            newObject.put(JsonAttributes.WORKFLOW_BASE_STATE,
                                    condition.getData().getToState().getBaseState());
                            newObject.put(JsonAttributes.WORKFLOW_SUB_STATE,
                                    condition.getData().getToState().getSubState());
                        } else {
                            return Single.error(new ValidationException("Invalid BaseState for Transition"));
                        }
                    }
                    return Single.just(newObject.encode().get());
                });
    }

    private static Single<WorkflowManagerGetNextWorkflowStateTransitionsResponseV1> getFirstStateInWorkflow(
            DnpContextRx context, String json, JsonObject jsonObject, CommonConditionV1 condition) {

        condition.withId(jsonObject.getString(KEY))
                .withData(new Data()
                .withObjectType(jsonObject.getString(JsonAttributes.OBJECT_TYPE))
                .withPayloadRef(json)
                .withFromState(new WorkflowState().withBaseState(BEGIN_STATE)));

        WorkflowManagerGetNextWorkflowStateTransitionsV2 request =
                new WorkflowManagerGetNextWorkflowStateTransitionsV2();
        request.setData(new GetNextWorkflowStateTransitionRequestData()
                .withCompanyId("05e29290-e2ee-11ea-a1b1-0242ac11000c")
                //.withCompanyId("cf7cc7d9-8538-4fd8-b287-42c01efe0d46")
                .withObjectType(jsonObject.getString(JsonAttributes.OBJECT_TYPE))
                .withBaseState(BEGIN_STATE));

        return getNextStateInWorkflow(context, request);
    }

    private static Single<WorkflowManagerGetNextWorkflowStateTransitionsResponseV1> getNextStateInWorkflow(
            DnpContextRx context, WorkflowManagerGetNextWorkflowStateTransitionsV2 request) {
        return context.transport().events()
            .send(GET_NEXT_STATE, WORKFLOW_MANAGER_APP_NAME, request,
                    WorkflowManagerGetNextWorkflowStateTransitionsResponseV1.class)
            .onErrorResumeNext(ex -> {
                if (ex.getMessage().contains(NO_WORKFLOW_VERSION_FOUND_IN_CACHE)) {
                    context.log().warn("No workflow exists for object: " + request.getData().getObjectType(), ex);
                    return Single.just(new WorkflowManagerGetNextWorkflowStateTransitionsResponseV1());
                } else {
                    context.log().error("Error occurred while trying to retrieve next valid states: "
                            + request.getData().getObjectType(), ex);
                    return Single.error(ex);
                }
            });
    }

    /**
     * Send request to workflow manager for initial state information to begin the first transition.
     *
     * @param json      object being saved
     * @param context   Context for making requests
     * @param condition populated with information used for a transition
     * @param newObject translated object being saved
     * @return Response from workflow manager
     */
    private static Single<WorkflowManagerReadWorkflowVersionResponseV1> getBeginTransition(String json,
                                                                                           DnpContextRx context,
                                                                                           CommonConditionV1 condition,
                                                                                           JsonObject newObject) {
        condition.withId(newObject.getString(KEY))
                .withData(new Data()
                        .withObjectType(newObject.getString(JsonAttributes.OBJECT_TYPE))
                        .withPayloadRef(json)
                        .withFromState(new WorkflowState().withBaseState(BEGIN_STATE)));
        WorkflowManagerReadWorkflowVersionV1 request = new WorkflowManagerReadWorkflowVersionV1()
                .withData(new com.tracelink.dnp.pojos.workflowmanager.readworkflowversionv1.Data()
                        .withObjectType(getObjectTypeFromHeader(newObject))
                        .withOwnerId(context.headers().event().ownerId()));
        context.log().debug(
                "Workflow TLDBClientRxImpl Initializing workflow state for new object");
        //TODO Cache response to prevent strain on subsequent inserts
        return getWorkflow(context, newObject.getString(JsonAttributes.OBJECT_TYPE), request);
    }

    /**
     * Sends the request and handles the response for a workflow.
     * 
     * @param context Context for making requests
     * @param objectType Object for the workflow
     * @param request request used to retrieve a workflow
     * @return Response from workflow manager, can be empty if not found.
     */
    private static Single<WorkflowManagerReadWorkflowVersionResponseV1> getWorkflow(
            DnpContextRx context,
            String objectType,
            WorkflowManagerReadWorkflowVersionV1 request) {
        return context.transport().events()
                .send(READ_WORKFLOW_EVENT, WORKFLOW_MANAGER_APP_NAME,
                        request, WorkflowManagerReadWorkflowVersionResponseV1.class)
                .onErrorResumeNext(ex -> {
                    if (ex instanceof BadRequestException && ex.getMessage().contains(KEY_NOT_FOUND)) {
                        context.log().warn("No workflow exists for object: " + objectType, ex);
                        return Single.just(new WorkflowManagerReadWorkflowVersionResponseV1());
                    } else {
                        context.log().error("Unexpected error while trying to retrieve workflow: " + objectType, ex);
                        return Single.error(ex);
                    }
                });
    }

    @NotNull
    private static String getPrimaryKey(JsonObject newObject) {
        return newObject.getString(SCHEMA_ID)
                + SCHEMA_CONNECTOR + newObject
                .getString(KEY);
    }

    /**
     * If an object doesn't exist, the system needs to be able to parse a Begin state.
     *
     * @return begin state json
     */
    private static String getBeginStateJson() {
        return "{\n"
                + "    \"currentBaseState\": \"Begin\"\n"
                + "}";
    }

    /**
     * When requesting workflow version, the version is not included on the object type.
     *
     * @param newObject Object being saved
     * @return objectType without version
     */
    private static String getObjectTypeFromHeader(JsonObject newObject) {
        String objectType = newObject.getString(JsonAttributes.OBJECT_TYPE);
        String[] parsedObjectType = objectType.split(":");
        if (parsedObjectType.length > 1) {
            objectType = String.join(":", parsedObjectType[0], parsedObjectType[1]);
        }
        return objectType;
    }

    private static WorkflowManagerGetNextWorkflowStateTransitionsV2 createGetNextStateRequest(JsonObject jsonObject) {
        WorkflowManagerGetNextWorkflowStateTransitionsV2 request =
                new WorkflowManagerGetNextWorkflowStateTransitionsV2();
        request.setData(new GetNextWorkflowStateTransitionRequestData()
                .withCompanyId("05e29290-e2ee-11ea-a1b1-0242ac11000c")
                //.withCompanyId("cf7cc7d9-8538-4fd8-b287-42c01efe0d46")
                .withObjectType(jsonObject.getString(JsonAttributes.OBJECT_TYPE)));
        if (StringUtils.isNotBlank(jsonObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))) {
            request.getData().setBaseState(jsonObject.getString(JsonAttributes.WORKFLOW_BASE_STATE));
        }
        if (StringUtils.isNotBlank(jsonObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
            request.getData().setSubState(jsonObject.getString(JsonAttributes.WORKFLOW_SUB_STATE));
        }
        return request;
    }

    /**
     * Executes the condition java script snippet for custom transition.
     *
     * @return completable
     */
    private static Completable executeConditionJavaScript(JsonObject newObject,
                                                          JsonObject existingObject,
                                                          DnpContextRx context) {
        context.log().debug("TLDBWorkflowHelper: Starting Custom Transition Condition JS Execution.");
        return isSubStateChanged(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
            existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))
            ? getConditionJavascriptSnippet(newObject, existingObject, context)
                .flatMapCompletable(response -> Completable.merge(response.getData()
                    .getCustomTransitionConditionSnippets().stream().map(snippet -> Completable
                        .fromSingle(context.javaScript().execute(snippet.getCodeSnippet(), "evaluateCondition",
                            snippet.getArguments()))).collect(Collectors.toList())))
            : Completable.complete();
    }

    /**
     * Executes the transition action java script snippet for custom transition.
     *
     * @return completable
     */
    private static Completable executeTransitionActionJavaScript(CommonConditionV1 condition, DnpContextRx context) {
        context.log().debug("TLDBWorkflowHelper: Starting Custom Transition Action JS Execution.");
        return isSubStateChanged(condition.getData().getFromState().getSubState(),
            condition.getData().getToState().getSubState())
            ? getTransitionJavascriptSnippet(condition, context)
            .flatMapCompletable(response -> Completable.merge(response.getData()
                .getCustomTransitionActionSnippets().stream().map(snippet -> Completable
                    .fromSingle(context.javaScript().execute(snippet.getCodeSnippet(), "triggerTransition",
                        snippet.getArguments()))).collect(Collectors.toList())))
            : Completable.complete();
    }

    private static Single<WorkflowManagerGetTransitionConditionsResponseV1> getConditionJavascriptSnippet(
            JsonObject newObject, JsonObject existingObject, DnpContextRx context) {
        WorkflowManagerGetTransitionConditionsV1 request = new WorkflowManagerGetTransitionConditionsV1()
                .withData(new GetTransitionConditionsData()
                .withCompanyId("05e29290-e2ee-11ea-a1b1-0242ac11000c")
                //.withCompanyId("cf7cc7d9-8538-4fd8-b287-42c01efe0d46")
                .withObjectTypeFqn(newObject.getString(JsonAttributes.OBJECT_TYPE))
                .withFromState(new TransitionFromStateTypeDefinition()
                    .withBaseStateName(existingObject.getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .withToState(new TransitionToStateTypeDefinition()
                    .withBaseStateName(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))));
        if (StringUtils.isNotBlank(existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
            request.getData().getFromState()
                .setSubStateName(existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE));
        }
        if (StringUtils.isNotBlank(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
            request.getData().getToState().setSubStateName(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE));
        }

        context.log().debug("TLDBWorkflowHelper: Retrieving Condition JS Snippets.");
        return context.transport().events()
            .send(GET_CONDITION_JS, WORKFLOW_MANAGER_APP_NAME,
                request, WorkflowManagerGetTransitionConditionsResponseV1.class)
            .onErrorResumeNext(ex -> {
                context.log().error("Unable to retrieve condition js snippet", ex);
                return Single.error(ex);
            });
    }

    private static Single<WorkflowManagerGetTransitionActionsResponseV0> getTransitionJavascriptSnippet(
            CommonConditionV1 condition, DnpContextRx context) {
        WorkflowManagerGetTransitionActionsV0 request = new WorkflowManagerGetTransitionActionsV0()
                .withData(new ActionGetTransitionActionsRequestData()
                .withCompanyId("05e29290-e2ee-11ea-a1b1-0242ac11000c")
                //.withCompanyId("cf7cc7d9-8538-4fd8-b287-42c01efe0d46")
                .withObjectTypeFqn(condition.getData().getObjectType())
                .withFromState(new com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv0
                        .TransitionFromStateTypeDefinition()
                    .withBaseStateName(condition.getData().getFromState().getBaseState()))
                .withToState(
                    new com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv0.TransitionToStateTypeDefinition()
                    .withBaseStateName(condition.getData().getToState().getBaseState())));
        if (StringUtils.isNotBlank(condition.getData().getFromState().getSubState())) {
            request.getData().getFromState()
                .setSubStateName(condition.getData().getFromState().getSubState());
        }
        if (StringUtils.isNotBlank(condition.getData().getToState().getSubState())) {
            request.getData().getToState().setSubStateName(condition.getData().getToState().getSubState());
        }

        context.log().debug("TLDBWorkflowHelper: Retrieving Transition JS Snippets.");
        return context.transport().events()
            .send(GET_TRANSITION_JS, WORKFLOW_MANAGER_APP_NAME,
                request, WorkflowManagerGetTransitionActionsResponseV0.class)
            .onErrorResumeNext(ex -> {
                context.log().error("Unable to retrieve condition js snippet", ex);
                return Single.error(ex);
            });
    }
}