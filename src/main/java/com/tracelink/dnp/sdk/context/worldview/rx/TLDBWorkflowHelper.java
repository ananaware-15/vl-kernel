/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.pojos.workflowmanager.actiontransitionmessagev1.WorkflowManagerActionTransitionMessageV1;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.json.JsonAttributes;

import org.apache.commons.lang3.tuple.Pair;
import org.jetbrains.annotations.NotNull;

import java.time.Instant;

import io.reactivex.Completable;
import io.reactivex.Single;

public class TLDBWorkflowHelper {
    private static final String KEY = "id";
    private static final String DATA = "data";
    private static final String SCHEMA_ID = "schemaId";
    private static final String SCHEMA_CONNECTOR = "#";
    private static final String CONDITION_HANDLER_EVENT = "common:condition:v1";
    private static final String TRANSITION_HANDLER_EVENT = "common:transition:v1";
    private static final String TRANSITION_MESSAGE = "workflow-manager:workflow-transition:v1";
    private static final String DOCUMENT_NOT_FOUND = "Document not found: ";

    /**
     * Determine if workflows needs to be processed, and handle the conditions if applicable.
     *
     * @param json           new object payload
     * @param context        write context
     * @param bypassWorkflow true if workflows should be skipped
     * @param condition      Condition request to be populated
     * @param tldb           Database for existing object read
     * @return true if the transition is valid or no workflow is applicable.
     */
    public static Single<Boolean> processWorkflow(String json, WriteContext context, boolean bypassWorkflow,
                                                  CommonConditionV1 condition, TLDBClientRxImpl tldb) {
        return (bypassWorkflow ? Single.just(true) : handleWorkflowConditions(json, context, condition, tldb))
                .flatMap(isValidTransition -> {
                    if (isValidTransition) {
                        return Single.just(true);
                    } else {
                        return Single.error(new ValidationException("Invalid transition"));
                    }
                });
    }

    /**
     * Triggers workflow pre condition handler.
     *
     * @param json      string representation of the object.
     * @param context   context
     * @param condition Condition request to be populated
     * @param tldb      Database for existing object read
     * @return Boolean indicating if the transition is valid
     */
    private static Single<Boolean> handleWorkflowConditions(String json, WriteContext context,
                                                            CommonConditionV1 condition, TLDBClientRxImpl tldb) {
        return JsonObject.fromJson(json)
                .toSingle()
                .flatMap(newObject -> {
                    Single<Boolean> result = Single.just(true);
                    if (newObject.containsKey(DATA)
                            && newObject.getJsonObject(DATA)
                            .containsKey(JsonAttributes.WORKFLOW_BASE_STATE)) {
                        result = isValidTransition(json, context, newObject, condition, tldb);
                    }
                    return result;
                });
    }

    /**
     * Checks if the transition for an object is valid.
     *
     * @param json      string representation of the object.
     * @param context   write context
     * @param newObject json representation of the object.
     * @param condition Condition request to be populated
     * @param tldb      Database for existing object read
     * @return Boolean indicating if the transition is valid
     */
    private static Single<Boolean> isValidTransition(String json, WriteContext context, JsonObject newObject,
                                                     CommonConditionV1 condition, TLDBClientRxImpl tldb) {

        return Try.of(() -> {
                    if (context.getDnpContextRx().isPresent()) {
                        //TODO TLNK-18689
                        //Reach out to Workflow Manager

                        //Call workflow-manger:read-workflow-version
                        //payload.data.baseStats will have a list of base states
                        //payload.data.transitions will have a list of transitions, including
                            //transitionName, TransitionDescription, fromState, toState



                        //Once Jeys changes are merged in,
                            //Update begin transition method with
                            //"After the read call but before the assignment"
                            //If the user provides a to state, validate its the correct one by comparing with the response
                            //If the user provides no to state, no validation is needed since
                            // we already know the to state anyways from the response


                        return ReadContext.builder(context.getDnpContextRx().get()).build();
                    } else {
                        throw new ValidationException("dnpContextRx is null");
                    }
                }
        )
                .toSingle()
                .flatMap(readContext -> tldb.readObject(getPrimaryKey(newObject), readContext))
                .flatMap(jsonString -> {
                    String existingJson = jsonString;
                    if (jsonString.contains(DOCUMENT_NOT_FOUND)) {
                        existingJson = getBeginStateJson();
                    }
                    return JsonObject.fromJson(existingJson).toSingle();
                })
                .flatMap(existingObject -> invokeConditionHandler(json, context, newObject, existingObject, condition));
    }

    /**
     * Invokes the condition handler to validate transition.
     *
     * @param json           string representation of the object.
     * @param context        write context
     * @param newObject      json representation of the object
     * @param existingObject pair of existing base and sub states.
     * @param condition      Condition request to be populated (must not be null)
     * @return Boolean indicating if the transition is valid
     */
    private static Single<Boolean> invokeConditionHandler(String json, WriteContext context,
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
                                //TODO: extract the state from inner data in 'getConditionState', handle exceptions
                                .withBaseState(getConditionState(newObject, JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(getConditionState(newObject, JsonAttributes.WORKFLOW_SUB_STATE)))
                        .withFromState(new WorkflowState()
                                .withBaseState(getConditionState(existingObject, JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(getConditionState(existingObject, JsonAttributes.WORKFLOW_SUB_STATE))));
        Single<Boolean> result = Single.just(true);
        if (!condition.getData().getFromState().equals(condition.getData().getToState())) {
            result = Single.just(context.getDnpContextRx())
                    .flatMap(dnpContextRx -> {
                        if (dnpContextRx.isPresent()) {
                            context.getDnpContextRx().get().log().debug(
                                    "Workflow TLDBClientRxImpl invoking the condition handler");
                            return dnpContextRx.get().transport().events()
                                    .send(CONDITION_HANDLER_EVENT,
                                            condition, CommonConditionResponseV1.class);
                        } else {
                            return Single.error(new ValidationException("dnpContextRx is null"));
                        }
                    })
                    .map(response -> response.getData().getIsConditionSuccess());
        }
        return result;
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
                                                                       WriteContext context, WriteResult result) {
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
                                                                      WriteContext context,
                                                                      WriteResult result) {
        return invokeTransitionMessage(condition, context)
                .andThen(invokeTransitionHandler(condition, context, result));
    }

    /**
     * Publish the transition message notification to the transition topic
     *
     * @param context   write context
     * @param condition Condition request to be populated
     * @return Completable Status of publishing the transition
     */
    private static Completable invokeTransitionMessage(CommonConditionV1 condition, WriteContext context) {
        WorkflowManagerActionTransitionMessageV1 transitionMessage = new WorkflowManagerActionTransitionMessageV1()
                .withData(new com.tracelink.dnp.pojos.workflowmanager.actiontransitionmessagev1.Data()
                        .withTransitionDateTimeMillis(Instant.now().toEpochMilli())
                        .withObjectType(condition.getData().getObjectType())
                        .withTransitionPayload(condition.getData().getPayloadRef())
                        .withTransitionFromState(new com.tracelink.dnp.pojos.workflowmanager
                                .actiontransitionmessagev1.TransitionFromStateTypeDefinition()
                                .withBaseStateName(condition.getData().getFromState().getBaseState())
                                .withSubStateName(condition.getData().getFromState().getSubState()))
                        .withTransitionToState(new com.tracelink.dnp.pojos.workflowmanager
                                .actiontransitionmessagev1.TransitionToStateTypeDefinition()
                                .withBaseStateName(condition.getData().getToState().getBaseState())
                                .withSubStateName(condition.getData().getToState().getSubState())));

        return Single.just(context.getDnpContextRx())
                .flatMapCompletable(dnpContextRx -> {
                    if (dnpContextRx.isPresent()) {
                        context.getDnpContextRx().get().log().info(
                                "Workflow TLDBClientRxImpl invoking the transition message notification");
                        return dnpContextRx.get().transport().messages()
                                .publishFact(TRANSITION_MESSAGE, transitionMessage);
                    } else {
                        return Completable.error(new ValidationException("dnpContextRx is null"));
                    }
                });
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
                                                                              WriteContext context,
                                                                              WriteResult result) {
        CommonTransitionV1 transition = new CommonTransitionV1()
                .withId(condition.getId())
                .withData(new com.tracelink.dnp.pojos.common.transitionv1.Data()
                        .withObjectType(condition.getData().getObjectType())
                        .withPayloadRef(condition.getData().getPayloadRef())
                        .withFromState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState()
                                .withBaseState(condition.getData().getFromState().getBaseState())
                                .withSubState(condition.getData().getFromState().getSubState()))
                        .withToState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState()
                                .withBaseState(condition.getData().getToState().getBaseState())
                                .withSubState(condition.getData().getToState().getSubState())));
        return Single.just(context.getDnpContextRx())
                .flatMap(dnpContextRx -> {
                    if (dnpContextRx.isPresent()) {
                        context.getDnpContextRx().get().log().debug(
                                "Workflow TLDBClientRxImpl invoking the transition  handler");
                        return dnpContextRx.get().transport().events()
                                .send(TRANSITION_HANDLER_EVENT,
                                        transition, CommonTransitionResponseV1.class);
                    } else {
                        return Single.error(new ValidationException("dnpContextRx is null"));
                    }
                })
                .flatMap(response -> {
                    if (response.getData().getIsTransitionSuccess()) {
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
        return !bypassWorkflow && !condition.getData().getFromState().equals(condition.getData().getToState());
    }

    @NotNull
    private static String getPrimaryKey(JsonObject newObject) {
        return newObject.getString(SCHEMA_ID)
                + SCHEMA_CONNECTOR + newObject
                .getString(KEY);
    }

    private static String getConditionState(JsonObject jsonObject, String key) {
        return jsonObject.getJsonObject("data").getString(key);
    }

    /**
     * If an object doesn't exist, the system needs to be able to parse a Begin state.
     * TODO Update this reference to the base object schema once that change is live
     *
     * @return begin state json
     */
    private static String getBeginStateJson() {
        return "{\n"
                + "    \"data\": {\n"
                + "        \"testBaseState\": \"Begin\",\n"
                + "        \"testSubState\": \"Begin\"\n"
                + "    }\n"
                + "}";
    }
}