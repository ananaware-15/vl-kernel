/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.solutionid.SolutionIdUtils;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.TransitionPostActionStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.adminutils.workflow.SubWorkflowData;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.api.exceptions.WorkflowProcessingException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.routemanager.RouteManager;
import com.tracelink.dnp.routemanager.RouteManagerFactory;
import com.tracelink.dnp.pojos.workflowmanager.actionretrieveworkflowresponsev5.BaseState;
import com.tracelink.dnp.pojos.workflowmanager.actionretrieveworkflowresponsev5.SubWorkflowInfo;
import com.tracelink.dnp.pojos.workflowmanager.actiontransitionmessagev1.WorkflowManagerActionTransitionMessageV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsresponsev1.WorkflowManagerGetTransitionActionsResponseV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv1.ActionGetTransitionActionsRequestData;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv1.WorkflowManagerGetTransitionActionsV1;
import com.tracelink.dnp.pojos.workflowmanager.gettransitionconditionsresponsev1.CodeSnippetTypeDefinition;
import com.tracelink.dnp.pojos.workflowmanager.rebuildcachemessagev1.WorkflowManagerRebuildCacheMessageV1;
import com.tracelink.dnp.pojos.workflowmanager.repopulateworkflowrequestdatav1.WorkflowManagerRepopulateWorkflowRequestDataV1;
import com.tracelink.dnp.pojos.workflowmanager.actionretrieveworkflowresponsev5.WorkflowManagerActionRetrieveWorkflowResponseV5;
import com.tracelink.dnp.pojos.workflowmanager.transactionworkflowpausemessagepayloadv1.WorkflowManagerTransactionWorkflowPauseMessagePayloadV1;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;

import com.tracelink.wv.utils.factgen.FactGenerator;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.Flowable;


import io.vertx.core.json.Json;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.jetbrains.annotations.NotNull;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_RESUBMIT_REQUEST_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;

public class WorldviewWorkflowHelper {
    private static final String KEY = "id";
    private static final String SCHEMA_ID = "schemaId";
    public static final String SCHEMA_CONNECTOR = "#";
    public static final String FAIL = "fail";
    public static final String RETRY = "retry";
    public static final String CONTINUE = "continue";
    public static final String FAILURE = "FAILURE";
    public static final String IN_PROGRESS = "IN_PROGRESS";
    public static final String DONE = "DONE";
    public static final String REDIS_KEY_PRE_RELOAD = "reloadWorkflow_";
    public static final long EXPIRY_TIME = 300L;
    public static final String TRANSITION_MESSAGE = "workflow-manager:workflow-transition:v1";
    public static final String TRANSITION_MESSAGE_V2 = "workflow-manager:workflow-transition:v2";
    private static final String WORKFLOW_ROUTE_CACHE_REBUILD_MESSAGE =
            "environment-manager:rebuildWorkflowRoutesCacheMessage:v1";
    private static final String WORKFLOW_VERSION_CACHE_REBUILD_MESSAGE_V2 =
            "environment-manager:rebuildWorkflowVersionCacheMessage:v2";
    private static final String WORKFLOW_ROUTE_CACHE_REBUILD_MESSAGE_V2 =
            "environment-manager:rebuildWorkflowRoutesCacheMessage:v2";
    private static final String WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2 =
            "workflow-manager:rebuildWorkflowDataCacheMessage:v2";
    private static final String WORKFLOW_RELOAD_WORKFLOW_EVENT_V1 =
            "workflow-manager:reload-workflow:v1";
    public static final String BEGIN_STATE = "Begin";
    public static final String END_STATE = "End";
    public static final String NULL_SUB_STATE = "null";
    private static final String WORKFLOW_MANAGER_APP_NAME = "workflow-manager";
    private static final String GET_CONDITION_JS = "workflow-manager:get-transition-conditions:v2";
    private static final String GET_TRANSITION_JS = "workflow-manager:get-transition-actions:v1";
    public static final String INVALID_TRANSITION = "Invalid transition ";
    public static final String VALIDATION_FAILED = "validation-failed";
    public static final String IS_RESPONSE_SENT_VALIDATION = "$.transactionDetails.isResponseSent";
    public static final String TRANSACTION_START_TIME_VALIDATION =
            "$.transactionDetails.transactionProcessingStartTime:";
    public static final String TRANSACTION_DURATION_VALIDATION = "$.transactionDetails.transactionProcessingDuration";
    public static final String TRANSACTION_PAUSED_TIME_VALIDATION = "$.transactionDetails.transactionPausedStartTime";
    public static final String TRANSACTION_PAUSED_DURATION_VALIDATION =
            "$.transactionDetails.transactionPausedDuration";
    private static final int GUID_SIZE = 36;
    public static final String REDIS_WORKFLOW_VERSION_HASH = "GLOBAL_WORKFLOW_VERSION";
    public static final String WORKFLOW_ROUTING_HASH = "WORKFLOW_ROUTING_TABLE:";
    public static final String REDIS_BASE_WORKFLOW_DATA_HASH = "GLOBAL_BASE_WORKFLOW_DATA";
    public static final String REDIS_SUB_WORKFLOW_DATA_HASH = "GLOBAL_SUB_WORKFLOW_DATA";
    public static final String REDIS_SUB_WORKFLOW_DIRECTORY_HASH = "WORKFLOW_DIRECTORY";
    public static final String REDIS_REBUILD_FLAG = "redisRebuildFlag";
    public static final String WORKFLOW_DIRECTORY_NONE = "NONE";
    public static final String WORKFLOW_DIRECTORY_KEY_NOT_FOUND = "Directory key not found";
    public static final String WORKFLOW_DIRECTORY_BASE_WORKFLOW = "BaseWorkflow";
    public static final String ROUTE_OWNER_ID = "routeOwnerId";
    public static final String RECENTLY_SENT_REBUILD = "recentlySentRebuild";
    public static final String MULTIPLE_STARTING_STATES = "Multiple possible starting states found. "
            + "Please provide desired state to transition to.";
    public static final String STARTING_SUB_STATE_NOT_SET = "SubStates are from starting baseState but none of them "
            + "is marked as startingSubstate";
    public static final String MULTIPLE_STARTING_DEFAULT_BASE_STATES = "Multiple default starting base states found.";
    public static final String NO_DEFAULT_STARTING_STATE = "Default starting base state not found.";
    public static final String BEGIN_TRANSITION_NOT_FOUND = "Begin to starting state transition not found.";
    public static final String STARTING_DEFAULT_BASE_STATES_DOESNT_HAVE_SUB_STATE = "Default starting baseState does "
            + "not have any default starting subState";
    public static final String MULTIPLE_STARTING_SUB_STATES = "Multiple default starting subStates found.";
    public static final String NO_DEFAULT_TRANSITIONS_NONE_PROVIDED = "There are no default states to transition "
            + "to and no state was specified.";
    public static final String TRANSACTION_WORKFLOW_UPDATE_WORKFLOW_STATE_FAILED = "Workflow States cannot change "
            + "when process status is ACTIVE or SUBMITTED, or while unpausing or re-submitting.";
    public static final String TRANSACTION_WORKFLOW_UPDATE_ACTIVE_FAIL = "Cannot update when process status is ACTIVE";
    public static final String TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL = "Cannot update header fields when "
            + "process status is SUBMITTED";
    public static final String TRANSACTION_WORKFLOW_UPDATE_ERROR_RETRYABLE_FAIL = "Cannot update when process status "
            + "is RETRYING";
    public static final String TRANSACTION_WORKFLOW_UPDATE_SUCCESS_FAIL = "Cannot update header fields when process "
            + "status is DONE";
    public static final String TRANSACTION_WORKFLOW_UPDATE_ERROR_FATAL_FAIL = "Cannot update header fields when "
            + "process status is ERROR";
    public static final String TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL = "Cannot update header fields when "
            + "process status is PAUSED";
    public static final String TRANSACTION_WORKFLOW_UPDATE_PENDING_START_STATE_FAILED = "PENDING_START process status "
            + "can only be updated to SUBMITTED";
    public static final String TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED = "PAUSED process status can only "
            + "be updated to SUBMITTED or DONE";
    public static final String TRANSACTION_WORKFLOW_UPDATE_BTPA_FAILED = "Base State Transition Post Action can only "
            + "be removed and only if the process status is PAUSED";
    public static final String TRANSACTION_WORKFLOW_UPDATE_CTPA_FAILED = "Custom Transition Post Action can only"
            + "be removed and only if the process status is PAUSED";
    public static final String TRANSACTION_WORKFLOW_CREATE_FAILED = "New Transaction Workflows must be set to "
            + "PENDING_START or SUBMITTED";

    public enum S3WriteOperation {
        CREATE,
        UPDATE
    }

    /**
     * Determine if workflows needs to be processed, and handle the conditions if applicable.

     * @param newObject      object being saved
     * @param context        write context
     * @param bypassWorkflow true if workflows should be skipped
     * @param condition      Condition request to be populated
     * @param wvClient       Worldview client for existing object read
     * @param redisClient    redis client
     * @param objectIdentifier identifier for the Workflow object (primary key for TLDB, object path for S3)
     * @param subWorkflowIdAndVersion subWorkflowId and workflow version
     * @param workflowData workflow data blob
     * @return completes if the transition is valid or no workflow is applicable.
     */
    public static Completable processWorkflow(JsonObject newObject, DnpContextRx context, boolean bypassWorkflow,
                                              CommonConditionV1 condition,
                                              WorkflowWorldviewAdapter wvClient,
                                              RedisClient redisClient, String objectIdentifier,
                                              Pair<String, String> subWorkflowIdAndVersion, WorkflowData workflowData) {
        context.log().debug("Are we bypassing workflow: " + bypassWorkflow);
        return (bypassWorkflow ? Completable.complete()
                : handleWorkflowConditions(newObject, context, condition, wvClient, redisClient, objectIdentifier,
                subWorkflowIdAndVersion, workflowData));
    }

    /**
     * Processes multiple workflow objects.
     *
     * @param context - dnp context
     * @param helper - helper class to hold bulk operation values
     * @return completes if all object transitions are valid, returns list of errors otherwise
     */
    public static Completable bulkProcessWorkflow(DnpContextRx context, BulkOperationHelper helper) {
        return Observable.fromIterable(helper.getModifiedJsons())
                .flatMapSingle(modifiedJson -> JsonObject.fromJson(modifiedJson).toSingle())
                .concatMapCompletable(jsonObject -> WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(
                                context, jsonObject, helper.getRedisClient(), helper.isBypassWorkflow())
                        .flatMapCompletable(typeVersionOwner -> {
                            CommonConditionV1 condition =
                                    helper.getConditionMap().get(jsonObject.getString(JsonAttributes.ID));
                            condition.getAdditionalProperties().put(ROUTE_OWNER_ID, typeVersionOwner.getRight());
                            WorkflowData workflowData = new WorkflowData();
                            return WorldviewWorkflowHelper.processWorkflow(
                                            jsonObject, context, helper.isBypassWorkflow(), condition,
                                            helper.getTldbClient().createWorkflowWorldviewAdapter(),
                                            helper.getRedisClient(), getPrimaryKey(jsonObject),
                                            Pair.of(typeVersionOwner.getLeft(), typeVersionOwner.getMiddle()),
                                            workflowData)
                                    .andThen(Completable.defer(() -> {
                                        helper.getWorkflowDataMap().put(WorldviewWorkflowHelper
                                                .getObjectTypeFromJson(context, jsonObject), workflowData);
                                        return Completable.complete();
                                    }));
                        })
                        .onErrorResumeNext(x -> {
                            helper.getErrorList().add(jsonObject.getString(JsonAttributes.ID) + ":"
                                    + x.getMessage());
                            return Completable.complete();
                        }))
                .andThen(Completable.defer(() -> helper.getErrorList().isEmpty()
                        ? Completable.complete()
                        : Completable.error(new ValidationException(String.join(",",
                        helper.getErrorList())))));
    }

    /**
     * Processes multiple workflows for a batch write.
     *
     * @param context - dnp context
     * @param helper - bulk operation helper object
     * @return map of actions and jsons for a batch write
     */
    public static Single<Map<FactGenerator.Action, List<String>>> bulkProcessWorkflowsForBatchWrite(
            DnpContextRx context, BulkOperationHelper helper) {
        helper.setModifiedJsons(helper.getJsonMap().get(FactGenerator.Action.CREATE));
        return processBatchWriteCreate(context, helper)
                .flatMap(updatedHelper -> {
                    if (Objects.nonNull(helper.getJsonMap().get(FactGenerator.Action.UPDATE))) {
                        updatedHelper.setModifiedJsons(helper.getJsonMap().get(FactGenerator.Action.UPDATE));
                        return processBatchWriteUpdate(context, updatedHelper);
                    } else {
                        return Single.just(updatedHelper.getJsonMap());
                    }
                });
    }

    /**
     * Processes the workflows for object creation from a batch write.
     *
     * @param context - dnp context rx
     * @param helper - workflow batch write helper
     * @return Workflow batch write helper
     */
    private static Single<BulkOperationHelper> processBatchWriteCreate(DnpContextRx context,
                                                                       BulkOperationHelper helper) {
        context.log().debug("Processing batch create for jsons: {}", helper.getModifiedJsons());
        return CollectionUtils.isNotEmpty(helper.getModifiedJsons())
                ? beginMultipleTransitions(context, helper).flatMap(newCreateJsons -> {
                    helper.getJsonMap().replace(FactGenerator.Action.CREATE, newCreateJsons);
                    return Single.just(helper);
                })
                : Single.just(helper);
    }

    /**
     * Processes the workflows for object updates from a batch write.
     *
     * @param context - dnp context rx
     * @param helper - workflow batch write helper
     * @return Action map
     */
    private static Single<Map<FactGenerator.Action, List<String>>> processBatchWriteUpdate(DnpContextRx context,
                                                                                           BulkOperationHelper helper) {
        context.log().debug("Processing batch update for jsons: {}", helper.getModifiedJsons());
        if (CollectionUtils.isNotEmpty(helper.getModifiedJsons())) {
            return bulkProcessWorkflow(context, helper).andThen(Single.just(helper))
                    .map(updatedHelper -> {
                        List<String> jsons = new ArrayList<>();
                        //Create a copy of the list that uses a new reference. BatchWrite operations will update the
                        // original reference of the list from these maps with values that break workflow processing.
                        if (updatedHelper.getJsonMap().get(FactGenerator.Action.CREATE) != null
                                && updatedHelper.getJsonMap().get(FactGenerator.Action.UPDATE) != null) {
                            jsons = Stream.concat(updatedHelper.getJsonMap().get(FactGenerator.Action.CREATE).stream(),
                                            updatedHelper.getJsonMap().get(FactGenerator.Action.UPDATE).stream())
                                    .collect(Collectors.toList());
                        } else if (updatedHelper.getJsonMap().get(FactGenerator.Action.CREATE) != null) {
                            jsons = new ArrayList<>(updatedHelper.getJsonMap().get(FactGenerator.Action.CREATE));
                        } else if (updatedHelper.getJsonMap().get(FactGenerator.Action.UPDATE) != null) {
                            jsons = new ArrayList<>(updatedHelper.getJsonMap().get(FactGenerator.Action.UPDATE));
                        }
                        helper.setModifiedJsons(jsons);
                        return updatedHelper.getJsonMap();
                    });
        } else {
            return Single.just(helper.getJsonMap());
        }
    }

    /**
     * Triggers workflow pre condition handler.
     *
     * @param newObject object being saved
     * @param context   context
     * @param condition Condition request to be populated
     * @param wvClient  Worldview client for existing object read
     * @param redisClient redis client
     * @param subWorkflowIdAndVersion subWorkflowId and workflow version id
     * @param workflowData workflow data blob
     * @return Completable indicating if the transition is valid
     */
    private static Completable handleWorkflowConditions(JsonObject newObject, DnpContextRx context,
                                                        CommonConditionV1 condition,
                                                        WorkflowWorldviewAdapter wvClient,
                                                        RedisClient redisClient,
                                                        String objectIdentifier,
                                                        Pair<String, String> subWorkflowIdAndVersion,
                                                        WorkflowData workflowData) {
        Timer.Sample timerMeasure = Timer.start();
        Completable result = Completable.complete();
        if (newObject.containsKey(JsonAttributes.WORKFLOW_BASE_STATE)) {
            result = getWorkflowDataAndCheckValidTransition(newObject, context, condition, wvClient,
                    redisClient, timerMeasure, objectIdentifier, subWorkflowIdAndVersion, workflowData);
        }
        return result;
    }

    /**
     * Get workflow type and version from Redis
     *
     * @param context        context
     * @param modifiedJson   object being saved
     * @param redisClient    redis client
     * @param bypassWorkflow allows the bypass of workflow operations
     * @return Pair of workflow type and version and ownerId
     */
    public static Single<Triple<String, String, String>> getSubWorkflowAndVersionAndOwner(
            DnpContextRx context, JsonObject modifiedJson, RedisClient redisClient, boolean bypassWorkflow) {
        if (bypassWorkflow) {
            return Single.just(Triple.of(null, null, null));
        } else {
            return workflowVersionExistsInRedis(context, redisClient,
                    modifiedJson.getString(JsonAttributes.OBJECT_TYPE))
                    .flatMap(versionIdOwnerId -> StringUtils.isEmpty(versionIdOwnerId.getLeft())
                            ? Single.just(Triple.of(null, null, null))
                            : getSubWorkflowIdWithOldKeyFallback(context, redisClient, modifiedJson)
                            .map(subWorkflowId -> Triple.of(subWorkflowId, versionIdOwnerId.getLeft(),
                                    versionIdOwnerId.getRight())));
        }
    }

    /**
     * Fetches the sub workflow ID from redis if it is configured for the object type in the modified json.
     * This will check 'WORKFLOW_DIRECTORY:contextualOwner' for 'solutionId|objectTypeFqn', if not found it will
     * try the prometheus directory table, if not found it will fall back to the old directory key of just objectTypFqn
     * without a solutionId.
     *
     * @param context DNP Context
     * @param redisClient Access to redis
     * @param modifiedJson Object that may have a (sub) workflow.
     * @return Sub Workflow ID if it exists, or empty string
     */
    private static Single<String> getSubWorkflowIdWithOldKeyFallback(
            DnpContextRx context, RedisClient redisClient, JsonObject modifiedJson) {
        String objectType = WorldviewWorkflowHelper.getObjectTypeFromJson(context, modifiedJson);
        String key = String.join("|", context.solution().id(), objectType);
        String tableName = String.join(":", REDIS_SUB_WORKFLOW_DIRECTORY_HASH,
                context.headers().event().contextualOwner());
        return getSubWorkflowIdFromCompanyTableAndRebuildFlag(context, redisClient, key, tableName)
                .flatMap(id -> StringUtils.isEmpty(id)
                        && !StringUtils.equals(PROMETHEUS_OWNER_ID, context.headers().event().contextualOwner())
                        ? redisClient.rxGetHashFieldValue(
                                String.join(":", REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID), key)
                        .onErrorResumeNext(err -> Single.just(""))
                        : Single.just(id))
                .flatMap(id -> StringUtils.isEmpty(id)
                        ? getSubWorkflowIdFromRedisWithOldKeys(context, redisClient, modifiedJson)
                        : Single.just(id));
    }

    /**
     * Gets the subWorkflowId from redis for an object.
     *
     * @param contextRx - dnp context
     * @param redisClient - redis client
     * @param modifiedJson - object being saved
     * @return subWorkflowId
     */
    private static Single<String> getSubWorkflowIdFromRedisWithOldKeys(
            DnpContextRx contextRx, RedisClient redisClient, JsonObject modifiedJson) {
        return isCustomSolution(contextRx, redisClient)
                .flatMap(isCustomSolution -> checkWorkflowDirectoryTablesWithOldKeys(contextRx, redisClient,
                        WorldviewWorkflowHelper.getObjectTypeFromJson(contextRx, modifiedJson), isCustomSolution));
    }

    /**
     * Determine if there is a base or custom solution.
     *
     * @param context   - dnp context
     * @param redisClient - redis client
     * @return solution id
     */
    protected static Single<Boolean> isCustomSolution(DnpContextRx context, RedisClient redisClient) {
        if (StringUtils.equals(context.headers().event().contextualOwner(), PROMETHEUS_OWNER_ID)) {
            return Single.just(false);
        } else {
            String appName = context.headers().event().appName();
            return redisClient.init().map(SolutionIdUtils::new)
                    .flatMap(solution -> solution.getSolutionIdFromAppNameAndOwnerId(
                            context.log(), appName, PROMETHEUS_OWNER_ID, context.headers().event().dataSpace())
                            .map(prometheusSolution ->
                                    !StringUtils.equals(context.solution().id(), prometheusSolution)))
                    .onErrorResumeNext(err -> Single.just(false));
        }
    }

    /**
     * Fetches workflow data from Redis and validates the transition.
     *
     * @param newObject    object being saved
     * @param context      context
     * @param condition    Condition request to be populated
     * @param wvClient     Worldview client for existing object read
     * @param redisClient  redis client
     * @param timerMeasure records time to process transition
     * @param objectIdentifier ID for the object e.g. primary key for TLDB, key relative for s3
     * @param subWorkflowAndVersion subWorkflowId and workflow version
     * @param workflowData workflow data blob
     * @return Completable if successful
     */
    private static Completable getWorkflowDataAndCheckValidTransition(
            JsonObject newObject, DnpContextRx context, CommonConditionV1 condition,
            WorkflowWorldviewAdapter wvClient, RedisClient redisClient, Timer.Sample timerMeasure,
            String objectIdentifier, Pair<String, String> subWorkflowAndVersion, WorkflowData workflowData) {
        return Single.just(subWorkflowAndVersion.getRight())
                .flatMapCompletable(workflowVersionId ->
                        validateTransitionCondition(
                                newObject, context, condition, wvClient, redisClient, timerMeasure,
                                subWorkflowAndVersion.getLeft(), workflowVersionId, objectIdentifier, workflowData));
    }

    /**
     * Determines if the workflow transition condition is valid for the object update.
     *
     * @param newObject         object being saved
     * @param context           context
     * @param condition         Condition request to be populated
     * @param wvClient          Worldview client for existing object read
     * @param redisClient       redis client
     * @param timerMeasure      records time to process transition
     * @param subWorkflowId      subWorkflowId
     * @param workflowVersionId base workflow version to read from (can be empty if it wasn't found by caller)
     * @param objectIdentifier ID for the object e.g. primary key for TLDB, key relative for s3
     * @param workflowData workflow data blob
     * @return completable if successful
     */
    private static Completable validateTransitionCondition(
            JsonObject newObject, DnpContextRx context, CommonConditionV1 condition,
            WorkflowWorldviewAdapter wvClient, RedisClient redisClient, Timer.Sample timerMeasure,
            String subWorkflowId, String workflowVersionId, String objectIdentifier, WorkflowData workflowData) {
        if (StringUtils.isNotEmpty(workflowVersionId)) {
            return isValidTransition(context, newObject, condition, wvClient, redisClient,
                    subWorkflowId, workflowVersionId, objectIdentifier, workflowData)
                    .doOnEvent(potentialError -> {
                        if (Objects.nonNull(potentialError)) {
                            incrementWorkflowProcessCounter(context,
                                    WorldviewWorkflowHelper.getObjectTypeFromJson(context, newObject),
                                    false, potentialError,
                                    GlobalConstants.WorkflowType.INTERACTIVE.toString());
                        }
                        Timer workflowProcessTimer = context.metric().timer(
                                WorldviewWorkflowHelper.class, "workflowProcessingUpdateTimer");
                        timerMeasure.stop(workflowProcessTimer);
                    });
        } else {
            return getWorkflowNotFoundError(context.headers().event().contextualOwner(),
                    newObject.getString(JsonAttributes.OBJECT_TYPE));
        }
    }

    /**
     * Formats an error for a workflow not being found for a company:objectType
     *
     * @param contextualOwner company for the workflow key
     * @param objectType      object for the workflow key
     * @return Error message
     */
    private static Completable getWorkflowNotFoundError(String contextualOwner, String objectType) {
        return Completable.error(new WorkflowProcessingException("Workflow not found in cache for: "
                + contextualOwner + ":" + objectType));
    }

    /**
     * Checks if the transition for an object is valid.
     *
     * @param context           write context
     * @param newObject         json representation of the object.
     * @param condition         Condition request to be populated
     * @param wvClient          Worldview client for existing object read
     * @param redisClient       redis client
     * @param subWorkflowId     subWorkflowId
     * @param workflowVersionId workflow version guid
     * @param objectIdentifier  ID for the object e.g. primary key for TLDB, key relative for s3
     * @param workflowData      workflow data blob
     * @return Completable indicating if the transition is valid
     */
    protected static Completable isValidTransition(
            DnpContextRx context, JsonObject newObject, CommonConditionV1 condition, WorkflowWorldviewAdapter wvClient,
            RedisClient redisClient, String subWorkflowId, String workflowVersionId, String objectIdentifier,
            WorkflowData workflowData) {
        return wvClient.readWorkflowObject(objectIdentifier)
                .flatMap(jsonString -> JsonObject.fromJson(jsonString).toSingle())
                .flatMapCompletable(existingObject -> {
                    Completable result = Completable.complete();
                    if (isWorkflowStateChanged(newObject, existingObject)) {
                        WorkflowState nextState = new WorkflowState()
                                .withBaseState(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE));
                        WorkflowState currentState = new WorkflowState()
                                .withBaseState(existingObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE));

                        result = validateWorkflowTransition(context, newObject, condition, redisClient, subWorkflowId,
                                workflowVersionId, workflowData, existingObject, nextState, currentState);
                    }
                    return result;
                });
    }

    /**
     * Checks that a workflow transition is valid because: There is a workflow transition from the current state
     * to the next state, and the base state condition event handler succeeds, and all custom transition condition
     * snippets succeed.
     *
     * @param context           write context
     * @param newObject         json representation of the object.
     * @param condition         Condition request to be populated
     * @param redisClient       redis client
     * @param subWorkflowId     subWorkflowId
     * @param workflowVersionId workflow version guid
     * @param workflowData      workflow data blob
     * @param nextState         Workflow state being transitioned to
     * @param currentState      Workflow state being transitioned from
     * @return Completable if valid; otherwise "invalid transition" error
     */
    private static Completable validateWorkflowTransition(
            DnpContextRx context, JsonObject newObject, CommonConditionV1 condition, RedisClient redisClient,
            String subWorkflowId, String workflowVersionId, WorkflowData workflowData, JsonObject existingObject,
            WorkflowState nextState, WorkflowState currentState) {
        return validateTransition(
                context, newObject, existingObject, redisClient, subWorkflowId, workflowVersionId, workflowData)
                .andThen(Completable.defer(() -> invokeConditionHandler(
                        context, newObject, existingObject, condition, redisClient)
                        .andThen(executeConditionJavaScript(
                                WorldviewWorkflowHelper.getObjectTypeFromJson(context, newObject), nextState,
                                currentState, condition, context, workflowData))))
                //If this is a transaction object that isn't PENDING_START or being SUBMITTED for the first time,
                //Update the BTPA/CTPA fields as well as tpaStatus for the next time the transaction gets submitted.
                .andThen(Completable.defer(() -> isTransactionWorkflow(newObject)
                        && !isUnsubmittedTransactionWorkflow((JsonObject) condition.getAdditionalProperties()
                        .get(JsonAttributes.TRANSACTION_DETAILS))
                        ? findPerformedTransition(context, condition, workflowData, newObject)
                        .flatMapCompletable(ign -> Completable.complete())
                        : Completable.complete()));
    }

    /**
     * Checks if the workflow state from the json is different from the json in the database.
     *
     * @param newObject - workflow json object
     * @param existingObject - workflow json object from the database
     * @return isWorkflowStateChanged boolean
     */
    private static boolean isWorkflowStateChanged(JsonObject newObject, JsonObject existingObject) {
        return !newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE)
                .equals(existingObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                || isSubStateChanged(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE));
    }


    /**
     * Checks if the sub state has changed.
     *
     * @param newSubState      - new sub state
     * @param existingSubState - existing sub state
     * @return boolean
     */
    public static boolean isSubStateChanged(String newSubState, String existingSubState) {
        return Objects.isNull(existingSubState)
                ? Objects.nonNull(newSubState)
                : Objects.isNull(newSubState) || !StringUtils.equals(newSubState, existingSubState);
    }

    /**
     * Validates the transition.
     *
     * @param dnpContextRx   - dnp context
     * @param newObject      - updated object
     * @param existingObject - existing object
     * @param redisClient    - redis client
     * @param subWorkflowId    - subWorkflowId
     * @param workflowVersionId - workflow version guid
     * @param workflowData     - workflow data blob
     * @return completable
     */
    private static Completable validateTransition(DnpContextRx dnpContextRx, JsonObject newObject,
                                                  JsonObject existingObject, RedisClient redisClient,
                                                  String subWorkflowId, String workflowVersionId,
                                                  WorkflowData workflowData) {
        return getNextStatesInWorkflowFromRedis(dnpContextRx, subWorkflowId,
                existingObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE), workflowVersionId, redisClient,
                workflowData)
                .map(response -> response.stream()
                        .filter(transition -> {
                                return StringUtils.equals(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                        transition.getBaseState()) && !isSubStateChanged(newObject
                                        .getString(JsonAttributes.WORKFLOW_SUB_STATE), transition.getSubState());
                            }
                        ).findAny())
                .flatMapCompletable(matchingTransition -> {
                    if (matchingTransition.isPresent()) {
                        return Completable.complete();
                    } else {
                        return Completable.error(new ValidationException(getInvalidTransitionError(
                                existingObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                                newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                                getObjectTypeFromJson(dnpContextRx, existingObject))));
                    }
                });
    }

    /**
     * Invokes the condition handler to validate transition.
     *
     * @param context        write context
     * @param newObject      json representation of the object
     * @param existingObject pair of existing base and sub states.
     * @param condition      Condition request to be populated (must not be null)
     * @param redisClient    redis client
     * @return Completable indicating if the transition is valid
     */
    private static Completable invokeConditionHandler(DnpContextRx context,
                                                      JsonObject newObject,
                                                      JsonObject existingObject,
                                                      CommonConditionV1 condition,
                                                      RedisClient redisClient) {
        //The information in this request will be necessary for the transition to avoid repeating another read and
        //comparison validation later, so it is assigned to the variable passed in by 'saveOne' and 'insertOne'.
        condition.withId(newObject.getString(KEY))
                .withData(new Data()
                        .withObjectType(newObject.getString(JsonAttributes.OBJECT_TYPE))
                        .withPayloadRef(newObject.toString())
                        .withToState(new WorkflowState()
                                .withBaseState(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                        .withFromState(new WorkflowState()
                                .withBaseState(existingObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(existingObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))));
        return sendConditionEvent(context, condition, redisClient);
    }

    /**
     * Sends the event to the app to evaluate the transition condition.
     *
     * @param context DNP Context
     * @param condition Evnet ot send
     * @param redisClient Redis client to check for rebuild
     * @return Completable if successful
     */
    public static Completable sendConditionEvent(
            DnpContextRx context, CommonConditionV1 condition, RedisClient redisClient) {
        Single<Boolean> result = Single.just(true);
        if (!condition.getData().getFromState().getBaseState()
                .equals(condition.getData().getToState().getBaseState())) {
            context.log().debug("Workflow TLDBClientRxImpl invoking the condition handler");

            result = checkRoutingTableAndRebuildFlag(context, condition, redisClient, "condition")
                    .flatMap(flagResponse -> context.transport().events().sendCondition(condition)
                        .map(response -> ((CommonConditionResponseV1) response).getData().getIsConditionSuccess()));
        }
        return result.flatMapCompletable(res ->
                res.booleanValue() ? Completable.complete() :
                        Completable.error(new ValidationException(getInvalidTransitionError(
                                condition.getData().getFromState().getBaseState(),
                                condition.getData().getFromState().getSubState(),
                                condition.getData().getToState().getBaseState(),
                                condition.getData().getToState().getSubState(),
                                condition.getData().getObjectType())))
        );
    }

    /**
     * Checks if Routing details are present in Manifest_Route
     * if it is not present check in redis if the process of being rebuilt.
     * True is redis is in the process of being rebuilt, false otherwise.
     *
     * @param context DNP Context
     * @param condition Evnet ot send
     * @param redisClient Redis client to check for rebuild
     * @param eventType Type of event transition or condition
     * @return Return the workflow rebuild flag or throw ex workflow processing is suspended.
     */
    private static Single<String> checkRoutingTableAndRebuildFlag(
            DnpContextRx context, CommonConditionV1 condition, RedisClient redisClient, String eventType) {
        RouteManager routeManager = RouteManagerFactory.getInstance().createRouteManager(context);
        var appName = context.headers().event().appName();
        String contextualOwner = context.headers().event().contextualOwner();
        return routeManager.getCurrentManifestForApp(appName, contextualOwner, false)
                .flatMap(manifestId -> StringUtils.isEmpty(manifestId)
                        ? routeManager.getDefaultManifestForApp(appName)
                        : Single.just(manifestId))
                .flatMap(manifestId -> {
                    if (StringUtils.isEmpty(manifestId)) {
                        context.log().debug("ManifestId is missing in the MANIFEST_ROUTES table, "
                                + "Hence falling back to checkRebuildFlag.");
                        return checkRebuildFlag(context, redisClient,
                                (String) condition.getAdditionalProperties().get(ROUTE_OWNER_ID));
                    }
                    String eventName = String.join(":", eventType,
                            condition.getData().getFromState().getBaseState(),
                            condition.getData().getToState().getBaseState(),
                            condition.getData().getObjectType());
                    var key = StringUtils.joinWith(COLON_DELIMITER, appName, eventName);
                    return routeManager.getRouteFQNForAppManifest(appName, manifestId, key)
                            .flatMap(fqn -> {
                                context.log().debug("Response from the MANIFEST_ROUTES table for key: " + key
                                        + " and Value: " + fqn);
                                if (StringUtils.isEmpty(fqn)) {
                                    return checkRebuildFlag(context, redisClient,
                                            (String) condition.getAdditionalProperties().get(ROUTE_OWNER_ID));
                                }
                                return Single.just("false");
                            });
                });
    }

    /**
     * If an object successfully saves a state change, trigger the transition aspect of workflow.
     *
     * @param condition                Condition request to be populated
     * @param bypassWorkflow           true if workflows should be skipped
     * @param context                  write context
     * @param workflowWorldviewAdapter Adapter that carries out workflow operations against WV client
     * @param redisClient              redis client
     * @param subWorkflowObjectType    Base object type if there is no sub object type
     * @param workflowData             workflow data blob
     * @param s3ClientOwner            Changes object workflow operations slightly
     * @return Status of the transition and write result
     */
    public static Single<JsonObject> processTransition(
            CommonConditionV1 condition, boolean bypassWorkflow, DnpContextRx context,
            WorkflowWorldviewAdapter workflowWorldviewAdapter, RedisClient redisClient, String subWorkflowObjectType,
            WorkflowData workflowData, S3ClientOwner s3ClientOwner) {
        boolean skipWorkflow = !shouldProcessTransition(condition, bypassWorkflow);
        context.log().debug("WORKFLOW: Should process transition: " + !skipWorkflow);
        if (skipWorkflow && Objects.nonNull(condition) && Objects.nonNull(
                condition.getAdditionalProperties().get(JsonAttributes.TRANSACTION_DETAILS))) {
            return JsonObject.fromJson(workflowWorldviewAdapter.getWrittenPayload(condition)).toSingle()
                    .flatMapCompletable(jsonPayload -> handlePotentialTransactionWorkflow(
                            condition, context, jsonPayload))
                    .andThen(Single.defer(() -> Single.just(new JsonObject())));
        } else if (!skipWorkflow) {
            condition.getData().setPayloadRef(workflowWorldviewAdapter.getWrittenPayload(condition));
            return startTransition(condition, context, redisClient, subWorkflowObjectType,
                    GlobalConstants.WorkflowType.INTERACTIVE.toString(), workflowData, s3ClientOwner,
                    workflowWorldviewAdapter)
                    .flatMap(updatedObject ->
                            handlePotentialTransactionWorkflow(condition, context, updatedObject)
                                    .andThen(Single.defer(() -> Single.just(updatedObject))));
        } else {
            return Single.just(new JsonObject());
        }
    }

    /**
     * If the object has a transaction workflow, there is a possibility it is being resubmitted after either
     * an object workflow operation or a basic data update and that message should be published automatically.
     *
     * @param condition     Workflow state information
     * @param context       DNP Context
     * @param updatedObject Object information that could've been altered by CTPA
     * @return Completable once successful
     */
    private static Completable handlePotentialTransactionWorkflow(
            CommonConditionV1 condition, DnpContextRx context, JsonObject updatedObject) {
        return Objects.nonNull(condition.getAdditionalProperties().get(JsonAttributes.TRANSACTION_DETAILS))
                ? unpauseOrResubmitTransactionWorkflowIfSubmittedStatus(context, condition, updatedObject)
                : Completable.complete();
    }

    /**
     * Checks if a transaction object was PAUSED or PAUSED_WITH_ERROR, and is being updated to SUBMITTED. If so,
     * send an unpause message for the transaction.
     * Alternatively, if the transaction was DONE or ERROR and set to submitted, send a new TransactionRequest
     * with the updated payload in a manner that doesn't reply to the original caller when the transaction is completed.
     *
     * @param context       DNP Context
     * @param condition     Status information
     * @param updatedObject Object information that could've been altered by CTPA
     * @return Completable if successful
     */
    protected static Completable unpauseOrResubmitTransactionWorkflowIfSubmittedStatus(
            DnpContextRx context, CommonConditionV1 condition, JsonObject updatedObject) {
        context.log().debug("Will try to resubmit the transaction if the processStatus has changed");
        JsonObject originalDetails = (JsonObject) condition.getAdditionalProperties()
                .get(JsonAttributes.TRANSACTION_DETAILS);
        TransactionProcessStatus originalStatus = Objects.nonNull(originalDetails)
                ? TransactionProcessStatus.fromValue(originalDetails.getString(JsonAttributes.PROCESS_STATUS)) : null;
        return Single.just(updatedObject)
                .flatMapCompletable(jsonPayload -> {
                    JsonObject newDetails = jsonPayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
                    TransactionProcessStatus newStatus = Objects.nonNull(newDetails)
                            ? TransactionProcessStatus.fromValue(newDetails.getString(JsonAttributes.PROCESS_STATUS))
                            : null;
                    Completable unpause = Completable.complete();
                    TLJsonObject payload = TLJsonObject.of(jsonPayload.getMap());
                    context.log().debug("Resubmit - old status: {}, new status: {}", originalStatus, newStatus);
                    if (isStatusPaused(originalStatus) && (newStatus.equals(TransactionProcessStatus.SUBMITTED)
                            || newStatus.equals(TransactionProcessStatus.DONE))) {
                        context.log().debug("Resubmitting paused transaction: {}",
                                payload.getString(JsonAttributes.ID));
                        if ((TransactionProcessStatus.PAUSED.equals(originalStatus)
                                || TransactionProcessStatus.PAUSED_WTH_ERROR.equals(originalStatus))
                                && newDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)
                                && newDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_START_TIME)) {
                            payload.put(JsonAttributes.TRANSACTION_DETAILS, calculateTransactionPauseTime(
                                    newDetails, newDetails.getLong(JsonAttributes.TRANSACTION_PAUSED_START_TIME)));
                        }
                        String owner = payload.getString(JsonAttributes.CONTEXTUAL_OWNER_ID);
                        String messageProcessingId = newDetails.getString(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID);
                        unpause = ((MessageClientRxImpl) context.transport().messages())
                                .unpauseTransactionWorkflowInternal(payload, messageProcessingId, owner);
                    } else if (isStatusCompleted(originalStatus)
                            && (newStatus.equals(TransactionProcessStatus.SUBMITTED))) {
                        context.log().debug("Resubmitting finished transaction: {}",
                                payload.getString(JsonAttributes.ID));
                        if (TransactionProcessStatus.ERROR.equals(originalStatus)
                                && newDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)
                                && newDetails.containsKey(JsonAttributes.TRANSACTION_PAUSED_START_TIME)) {
                            payload.put(JsonAttributes.TRANSACTION_DETAILS, calculateTransactionPauseTime(
                                    newDetails, newDetails.getLong(JsonAttributes.TRANSACTION_PAUSED_START_TIME)));
                        }
                        unpause = context.transport().messages().sendRequest(
                                MPF_TRANSACTION_WORKFLOW_RESUBMIT_REQUEST_TYPE,
                                originalDetails.getString(JsonAttributes.MESSAGE_SERVICE), payload);
                    }
                    return unpause;
                });
    }

    /**
     * If an object successfully saves a state change, trigger the transition aspect of workflow.
     *
     * @param context              Context for making requests
     * @param workflowTLDBAdapter Adapter that carries out workflow operations for TLDB
     * @param bulkOperationHelper Helper object for bulk operations with workflows
     * @return Status of the transition and write result
     */
    public static Single<Boolean> processMultipleTransitions(DnpContextRx context,
                                                             WorkflowTLDBAdapter workflowTLDBAdapter,
                                                             BulkOperationHelper bulkOperationHelper) {
        return Observable.fromIterable(bulkOperationHelper.getModifiedJsons())
                .flatMapSingle(modifiedJson -> Single.defer(() -> {
                            String objectType = WorldviewWorkflowHelper.getObjectTypeFromJson(context,
                                    JsonObject.fromJson(modifiedJson).get());
                            return WorldviewWorkflowHelper.processTransition(bulkOperationHelper.getConditionMap()
                                                    .get(JsonObject.fromJson(modifiedJson).get()
                                                            .getString(JsonAttributes.ID)),
                                            bulkOperationHelper.isBypassWorkflow(),
                                            context, workflowTLDBAdapter, bulkOperationHelper.getRedisClient(),
                                            objectType, bulkOperationHelper.getWorkflowDataMap().get(objectType), null)
                                    .onErrorResumeNext(err -> {
                                        bulkOperationHelper.getErrorList()
                                                .add(JsonObject.fromJson(modifiedJson).get()
                                                        .getString(JsonAttributes.ID) + ": " + err.getMessage());
                                        return Single.just(new JsonObject());
                                    });
                        }
                ))
                .toList()
                .flatMap((pair -> Single.defer(() -> bulkOperationHelper.getErrorList().isEmpty()
                        ? Single.just(true)
                        : Single.error(new BadRequestException(String.join(", ",
                        bulkOperationHelper.getErrorList()
                                + " The following objects were created/updated successfully: "
                                + createSuccessList(workflowTLDBAdapter.getData(), bulkOperationHelper.getErrorList())
                                + addDeleteListIntoError(bulkOperationHelper)))))));
    }

    /**
     * Create a list of objects that were successfully created or updated.
     *
     * @param results       Results of bulk operation
     * @param errorList     Errors that occurred during bulk operation
     * @return A formatted list of ids for objects where were successfully created/updated.
     */
    private static List<String> createSuccessList(List<WriteResultEntry> results, List<String> errorList) {
        List<String> formattedErrorList = errorList.stream()
                .map(err -> err.split(":")[0])
                .collect(Collectors.toList());
        return results.stream()
                .map(doc -> doc.primaryKey().split("#")[1])
                .filter(doc -> !formattedErrorList.contains(doc))
                .collect(Collectors.toList());
    }

    /**
     * Adds deleted object ids into message, if applicable.
     *
     * @param helper - Bulk Operation Helper object
     * @return delete ids if they exist
     */
    private static String addDeleteListIntoError(BulkOperationHelper helper) {
        if (MapUtils.isEmpty(helper.getJsonMap())
                || CollectionUtils.isEmpty(helper.getJsonMap().get(FactGenerator.Action.DELETE))) {
            return "";
        } else {
            return " The following ids were deleted: " + helper.getJsonMap().get(FactGenerator.Action.DELETE).stream()
                    .map(deleteKey -> StringUtils.split(deleteKey, "#")[1])
                    .collect(Collectors.toList());
        }
    }

    /**
     * Publishes the transition message and then invokes the transition handler
     *
     * @param condition                Condition request to be populated
     * @param context                  write context
     * @param redisClient              redis client
     * @param subWorkflowObjectType    Base object type if there is no sub object type
     * @param workflowProcessingType   workflow processing type (Interactive or message flow)
     * @param workflowData             workflow data blob
     * @param s3ClientOwner            Changes object workflow operations slightly
     * @param adapter                  Holds workflow object payload information
     * @return Status of the transition and write result
     */
    public static Single<JsonObject> startTransition(
            CommonConditionV1 condition, DnpContextRx context, RedisClient redisClient, String subWorkflowObjectType,
            String workflowProcessingType, WorkflowData workflowData, S3ClientOwner s3ClientOwner,
            WorkflowWorldviewAdapter adapter) {
        Timer.Sample timerMeasure = Timer.start();
        return JsonObject.fromJson(adapter.getWrittenPayload(condition)).toSingle()
                .flatMap(requestObject -> {
                    boolean isTransactionSubmitting = isSubmittedTransaction(condition, requestObject);
                    return invokeTransitionMessage(condition, context)
                            .andThen(S3ClientOwner.TRACELINK_TWF.equals(s3ClientOwner) || isTransactionSubmitting
                                    ? Single.just(requestObject)
                                    : executeTransitionActionJavaScript(condition, context, subWorkflowObjectType,
                                            workflowData, requestObject));
                })
                .flatMap(updatedObject -> invokeTransitionHandler(condition, context, redisClient)
                        .map(result -> updatedObject))
                .doOnEvent((response, potentialError) -> {
                    incrementWorkflowProcessCounter(context, condition.getData().getObjectType(),
                            Objects.isNull(potentialError), potentialError, workflowProcessingType);
                    Timer workflowProcessTimer = context.metric().timer(
                            WorldviewWorkflowHelper.class, "workflowTransitionTimer");
                    timerMeasure.stop(workflowProcessTimer);
                });
    }

    /**
     * Checks if a transaction is being resubmitted. If so, it will skip CTPA processing since that will happen in TWR.
     *
     * @param condition contains original status
     * @param json contains new status if updated
     * @return true if original status is PAUSED/PAUSED_WITH_ERROR, DONE, ERROR and new status is SUBMITTED
     */
    private static boolean isSubmittedTransaction(CommonConditionV1 condition, JsonObject json) {
        JsonObject originalDetails = (JsonObject) condition.getAdditionalProperties()
                .get(JsonAttributes.TRANSACTION_DETAILS);
        TransactionProcessStatus originalStatus = Objects.nonNull(originalDetails)
                ? TransactionProcessStatus.fromValue(originalDetails.getString(
                        JsonAttributes.PROCESS_STATUS))
                : TransactionProcessStatus.PENDING_START;
        JsonObject newDetails = json.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        TransactionProcessStatus newStatus = Objects.nonNull(newDetails)
                ? TransactionProcessStatus.fromValue(newDetails.getString(
                        JsonAttributes.PROCESS_STATUS))
                : TransactionProcessStatus.PENDING_START;
        return (isStatusPaused(originalStatus) || TransactionProcessStatus.DONE.equals(originalStatus)
                || TransactionProcessStatus.ERROR.equals(originalStatus))
                && newStatus.equals(TransactionProcessStatus.SUBMITTED);
    }

    /**
     * Publish the transition message notification to the transition topic
     *
     * @param context   write context
     * @param condition Condition request to be populated
     * @return Completable Status of publishing the transition
     */
    public static Completable invokeTransitionMessage(CommonConditionV1 condition, DnpContextRx context) {
        context.log().debug("WORKFLOW: Got to invokeTransitionMessage");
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

        context.log().debug("Workflow TLDBClientRxImpl invoking the transition message notification"
                + "for transition from " + condition.getData().getFromState().getBaseState()
                + " to " + condition.getData().getToState().getBaseState());
        String messageType = context.transport().messages().getMpfVersion() == MPFVersion.V1
                ? TRANSITION_MESSAGE : TRANSITION_MESSAGE_V2;
        return context.transport().messages().publishFact(messageType, transitionMessage);
    }

    /**
     * Invokes the handler responsible for processing a pause status message in the workflow.
     *
     * @param context             the execution context containing necessary dependencies and configurations
     * @param pauseStatusMessage the pause status message that needs to be processed
     * @param messageType         a string indicating the type/category of the pause message
     * @return a {@link Completable} that completes when the message handling logic finishes;
     *         emits an error if message processing fails
     */
    public static Completable invokePauseMessageHandler(
            DnpContextRx context,
            WorkflowManagerTransactionWorkflowPauseMessagePayloadV1 pauseStatusMessage, String messageType) {
        context.log().debug("Workflow TLDBClientRxImpl invoking the pause processStatus message "
                + "notification on messageType : " + messageType);
        return context.transport().messages().publishFact(messageType, pauseStatusMessage)
                .doOnError(err ->
                        context.log().warn(() -> "Failed to send the fact on messageType " + messageType, err))
                .onErrorComplete();
    }

    /**
     * Invokes a Decider request by publishing a message to the specified message service
     * using the provided message type and workflow payload.
     * @param contextRx The providing access to transport, configuration,
     *                  and execution context required to publish the decider request.
     * @param messageType The message type identifier used to route and process the decider request.
     * @param messageService The target message service to which the decider request is published.
     * @param workflowObject The workflow payload containing the data required by the decider to evaluate
     *
     * @return A {@link Completable} that completes when the decider request message
     *        has been successfully published, or emits an error if the publish
     *        operation fails.
     */
    public static Completable invokeDeciderRequest(
            DnpContextRx contextRx, String messageType, String messageService, TLJsonObject workflowObject) {
        contextRx.log().debug("Invoking the decider request for for messageType " + messageType);
        return contextRx.transport().messages()
                .sendRequest(messageType, messageService, workflowObject)
                .doOnError(err ->
                        contextRx.log().warn(
                                () -> "Sending the decider request failed for messageType "
                                        + messageType + " and messageService " + messageService, err)
                );
    }

    /**
     * Sent event to CommonTransitionEventHandler to delegate the transition.
     *
     * @param condition   Condition request to be populated
     * @param context     write context
     * @param redisClient redis client
     * @return Status of the transition and write result
     */
    private static Single<Boolean> invokeTransitionHandler(CommonConditionV1 condition,
                                                           DnpContextRx context,
                                                           RedisClient redisClient) {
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
        if (StringUtils.isNotBlank(condition.getData().getFromState().getSubState())) {
            transition.getData().getFromState()
                    .setSubState(condition.getData().getFromState().getSubState());
        }
        if (StringUtils.isNotBlank(condition.getData().getToState().getSubState())) {
            transition.getData().getToState()
                    .setSubState(condition.getData().getToState().getSubState());
        }
        context.log().debug("Workflow TLDBClientRxImpl invoking the transition handler");
        return checkRoutingTableAndRebuildFlag(context, condition, redisClient, "transition")
                .flatMap(flagValue -> {
                    context.log().debug("Attempting to send transition event with object type "
                            + transition.getData().getObjectType());
                    return context.transport().events().sendTransition(transition)
                            .onErrorResumeNext(err ->
                                    Single.error(new BadRequestException("The event saved changes to "
                                            + "your object and transitioned, but "
                                            + "post-transition events failed with the following error: "
                                            + err.getMessage(), err)))
                            .flatMap(response -> {
                                if (((CommonTransitionResponseV1) response).getData().getIsTransitionSuccess()) {
                                    return Single.just(true);
                                } else {
                                    return Single.error(new BadRequestException(
                                            "The event saved changes to your object and transitioned, "
                                                    + "but post-transition events failed."));
                                }
                            });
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
        return !bypassWorkflow
                && doesToStateExist(condition)
                && !condition.getData().getFromState().equals(condition.getData().getToState());
    }

    /**
     * Checks that data and to state on the condition object are not null, and base state is populated
     *
     * @param condition populated event signifies transition, blank event signifies ignore transition.
     * @return true if data and state are not null, and to state is populated.
     */
    private static boolean doesToStateExist(CommonConditionV1 condition) {
        return !(Objects.isNull(condition.getData())
                || Objects.isNull(condition.getData().getToState())
                || StringUtils.isEmpty(condition.getData().getToState().getBaseState()));
    }

    /**
     * If an object is being inserted for the first time, its initial workflow state must be populated.
     * Will be skipped if the user passed in the flag to bypass workflow.
     *
     * @param json           object being saved
     * @param context        Context for making requests
     * @param bypassWorkflow true if workflow operations should be bypassed
     * @param condition      populated with information used for a transition
     * @param redisClient    context for redis interactions
     * @param subWorkflowAndVersion Workflow Type (NONE, BaseWorkflow:GUID, SubWorkflow:GUID) and Version
     * @param workflowData workflow data blob
     * @return Json payload with the starting state
     */
    public static Single<String> beginTransition(String json,
                                                 DnpContextRx context, boolean bypassWorkflow,
                                                 CommonConditionV1 condition,
                                                 RedisClient redisClient,
                                                 Pair<String, String> subWorkflowAndVersion,
                                                 WorkflowData workflowData) {
        context.log().debug("Are we bypassing workflow: " + bypassWorkflow);
        return bypassWorkflow
                ? Single.just(json)
                : handleBeginTransition(json, context, condition, redisClient, subWorkflowAndVersion, workflowData);
    }

    /**
     * Call workflow manager to get the workflow information and populate the initial state.
     *
     * @param json      object being saved
     * @param context   Context for making requests
     * @param condition populated with information used for a transition
     * @param redisClient client for redis interactions
     * @param workflowData workflow data blob
     * @return Updated json body with transition
     */
    private static Single<String> handleBeginTransition(String json, DnpContextRx context,
                                                        CommonConditionV1 condition,
                                                        RedisClient redisClient,
                                                        Pair<String, String> subWorkflowAndVersion,
                                                        WorkflowData workflowData) {
        context.log().debug("Begin Transition for subWorkflowId: {} and workflowVersionId : {}",
                subWorkflowAndVersion.getLeft(), subWorkflowAndVersion.getRight());
        Timer.Sample timerMeasure = Timer.start();
        return JsonObject.fromJson(json).toSingle()
                .flatMap(newObject -> StringUtils.isEmpty(subWorkflowAndVersion.getRight())
                        ? Single.just(json)
                        : populateFirstTransition(json, newObject, context, condition,
                        subWorkflowAndVersion.getRight(), redisClient, subWorkflowAndVersion.getLeft(), workflowData)
                        .doOnEvent((response, potentialError) -> {
                            if (Objects.nonNull(potentialError)) {
                                incrementWorkflowProcessCounter(context,
                                        WorldviewWorkflowHelper.getObjectTypeFromJson(context, newObject),
                                        false, potentialError,
                                        GlobalConstants.WorkflowType.INTERACTIVE.toString());
                            }
                            Timer workflowProcessTimer = context.metric().timer(
                                    WorldviewWorkflowHelper.class, "workflowProcessingCreateTimer");
                            timerMeasure.stop(workflowProcessTimer);
                        }));
    }

    /**
     * If an object is being inserted for the first time, its initial workflow state must be populated.
     * Will be skipped if the user passed in the flag to bypass workflow.
     *
     * @param context              Context for making requests
     * @param bulkOperationHelper  Helper object for bulk operations with workflows
     * @return Single List of json objects update with transition info
     */
    public static Single<List<String>> beginMultipleTransitions(
            DnpContextRx context, BulkOperationHelper bulkOperationHelper) {
        return Observable.fromIterable(bulkOperationHelper.getModifiedJsons())
                .flatMapSingle(modifiedJson -> JsonObject.fromJson(modifiedJson).toSingle()
                        .flatMap(objType -> WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(
                                context, objType, bulkOperationHelper.getRedisClient(),
                                bulkOperationHelper.isBypassWorkflow()))
                        .flatMap(subWorkflowVersionOwner -> {
                            CommonConditionV1 condition = bulkOperationHelper.getConditionMap()
                                    .get(JsonObject.fromJson(modifiedJson).get().getString(JsonAttributes.ID));
                            WorkflowData workflowData = new WorkflowData();

                            condition.getAdditionalProperties().put(ROUTE_OWNER_ID, subWorkflowVersionOwner.getRight());
                            return WorldviewWorkflowHelper.beginTransition(
                                    modifiedJson, context, bulkOperationHelper.isBypassWorkflow(), condition,
                                            bulkOperationHelper.getRedisClient(),
                                            Pair.of(subWorkflowVersionOwner.getLeft(),
                                                    subWorkflowVersionOwner.getMiddle()), workflowData)
                                    .onErrorResumeNext(err -> {
                                        if (err instanceof BadRequestException) {
                                            bulkOperationHelper.getBadRequestErrorList()
                                                    .add(JsonObject.fromJson(modifiedJson).get()
                                                            .getString(JsonAttributes.ID) + ": " + err.getMessage());
                                        } else {
                                            bulkOperationHelper.getErrorList()
                                                    .add(JsonObject.fromJson(modifiedJson).get()
                                                            .getString(JsonAttributes.ID) + ": " + err.getMessage());
                                        }
                                        return Single.just(modifiedJson);
                                    })
                                    .map(updatedJson -> {
                                        bulkOperationHelper.getWorkflowDataMap()
                                                .put(WorldviewWorkflowHelper.getObjectTypeFromJson(context,
                                                        JsonObject.fromJson(updatedJson).get()), workflowData);
                                        return updatedJson;
                                    });
                        }))
                .toList()
                .flatMap(writeJson -> {
                    if (bulkOperationHelper.getErrorList().isEmpty()
                            && bulkOperationHelper.getBadRequestErrorList().isEmpty()) {
                        return Single.just(writeJson);
                    } else if (!bulkOperationHelper.getBadRequestErrorList().isEmpty()) {
                        return Single.error(new BadRequestException(String.join(", ",
                                bulkOperationHelper.getBadRequestErrorList())));
                    } else {
                        return Single.error(new WorkflowProcessingException(String.join(", ",
                                bulkOperationHelper.getErrorList())));
                    }
                });
    }

    /**
     * Checks if redis is in the process of being rebuilt.
     * True is redis is in the process of being rebuilt, false otherwise.
     *
     *
     * @param context                 context
     * @param workflowVersionKey      Key for getting the workflow version from the map
     * @param workflowVersionRedisMap map of values we got back from reading the workflow version and redisRebuildFlag
     * @return Return the workflow version from the redis map or throw ex workflow processing is suspended.
     */
    private static Single<Pair<String, String>> checkRebuildFlag(DnpContextRx context,
                                                                 String workflowVersionKey,
                                                                 Map<String, String> workflowVersionRedisMap) {
        String value = workflowVersionRedisMap.get(REDIS_REBUILD_FLAG);
        if (null != value) {
            switch (workflowVersionRedisMap.get(REDIS_REBUILD_FLAG)) {
                case "true":
                    return Single.error(new WorkflowProcessingException("Workflow Processing Suspended"));
                case "false":
                    return pullWorkflowVersionFromMap(workflowVersionKey, workflowVersionRedisMap);
                default:
                    context.log().error("Failed to get workflow version for: " + workflowVersionKey
                            + " Suspending workflow processing while version cache is rebuilt");
                    return sendCacheRebuildMessage(context, WORKFLOW_VERSION_CACHE_REBUILD_MESSAGE_V2)
                            .map(ign -> Pair.of("", ""));
            }
        } else {
            context.log().error("Failed to get workflow version for: " + workflowVersionKey
                    + " Suspending workflow processing while version cache is rebuilt");
            return sendCacheRebuildMessage(context, WORKFLOW_VERSION_CACHE_REBUILD_MESSAGE_V2)
                    .map(ign -> Pair.of("", ""));
        }
    }

    /**
     * Checks if redis is in the process of being rebuilt.
     * True is redis is in the process of being rebuilt, false otherwise.
     *
     * @return Return the workflow rebuild flag or throw ex workflow processing is suspended.
     */
    private static Single<String> checkRebuildFlag(DnpContextRx context, RedisClient redisClient, String ownerId) {
        if (StringUtils.isEmpty(ownerId)) {
            ownerId = context.headers().event().contextualOwner();
        }
        return redisClient.rxGetHashFieldValue(WORKFLOW_ROUTING_HASH + ownerId, REDIS_REBUILD_FLAG)
            .flatMap(value -> {
                switch (value) {
                    case "true":
                        return Single.error(new WorkflowProcessingException("Workflow Processing Suspended"));
                    case "false":
                        return Single.just(value);
                    default:
                        context.log().error("Failed to access workflow processing cache, "
                                + "Suspending workflow processing while route cache is rebuilt");
                        return sendCacheRebuildMessage(context, getEventRouteCacheRebuildMessageType(context));
                }
            }).onErrorResumeNext(e -> {
                if (e instanceof WorkflowProcessingException) {
                    return Single.error(e);
                } else {
                    context.log().error("Failed to access workflow processing cache, "
                            + "Suspending workflow processing while route cache is rebuilt");
                    return sendCacheRebuildMessage(context, getEventRouteCacheRebuildMessageType(context));
                }
            });
    }

    /**
     * Gets the message type needed to be sent for event routes redis rebuild.
     *
     * @param context DNP Context
     * @return V1 or V2 message type
     */
    private static String getEventRouteCacheRebuildMessageType(DnpContextRx context) {
        return context.transport().messages().getMpfVersion() == MPFVersion.V1
                ? WORKFLOW_ROUTE_CACHE_REBUILD_MESSAGE : WORKFLOW_ROUTE_CACHE_REBUILD_MESSAGE_V2;
    }

    /**
     * Pulls the workflow version from the map, or returns an error that it wasn't found.
     *
     * @param workflowVersionKey      Key for getting the workflow version from the map
     * @param workflowVersionRedisMap map of values we got back from reading the workflow version
     * @return workflow version and owner or "not found" error
     */
    private static Single<Pair<String, String>> pullWorkflowVersionFromMap(
            String workflowVersionKey, Map<String, String> workflowVersionRedisMap) {
        String version = workflowVersionRedisMap.get(workflowVersionKey);
        String ownerId = workflowVersionKey.split(":")[0];
        return StringUtils.isEmpty(version)
                ? Single.error(new KeyNotFoundException("Workflow version not found for: " + workflowVersionKey))
                : Single.just(Pair.of(version, ownerId));
    }

    /**
     * Checks redis for existence of workflow version.
     *
     * @param context     - dnp context
     * @param redisClient - wrapper for common logic for redis
     * @param objectType  - objectType for Workflow
     * @return workflow version id
     */
    public static Single<Pair<String, String>> workflowVersionExistsInRedis(
            DnpContextRx context, RedisClient redisClient, String objectType) {
        String contextualOwner = context.headers().event().contextualOwner();
        String workflowVersionKey = String.join(":", contextualOwner, objectType);
        context.log().debug("Searching for workflow version in cache for: {}", workflowVersionKey);
        return getWorkflowRedisResults(context, redisClient, objectType, contextualOwner, workflowVersionKey)
                .flatMap(workflowVersionRedisMapPair -> checkRebuildFlag(context, workflowVersionRedisMapPair.getLeft(),
                        workflowVersionRedisMapPair.getRight()))
                .onErrorResumeNext(err -> {
                    if (err instanceof KeyNotFoundException) {
                        context.log().debug("Workflow not found in cache, skipping workflow processing for: {}",
                                workflowVersionKey);
                        return Single.just(Pair.of("", ""));
                    } else {
                        return Single.error(err);
                    }
                });
    }

    /**
     * Retrieves the workflow version mapping from Redis based on the provided workflow
     * version key and contextual owner.
     * @param contextRx        the reactive DnpContext used for logging and contextual operations.
     * @param redisClient      the Redis client used to interact with the Redis cache.
     * @param workflowVersionKey the key used to fetch the workflow version from Redis.
     * @param contextualOwner  the contextual owner ID.
     * @return  emitting a {@link Map} with workflow version metadata.
     */
    private static Single<Map<String, String>> getWorkflowVersion(
            DnpContextRx contextRx, RedisClient redisClient, String workflowVersionKey, String contextualOwner) {
        var appName = contextRx.headers().event().appName();
        RouteManager routeManager = RouteManagerFactory.getInstance().createRouteManager(contextRx);
        return routeManager.getCurrentManifestForApp(appName, contextualOwner, false)
                .flatMap(manifestId -> StringUtils.isEmpty(manifestId)
                        ? routeManager.getDefaultManifestForApp(appName)
                        : Single.just(manifestId))
                .flatMap(manifestId -> {
                    if (StringUtils.isEmpty(manifestId)) {
                        contextRx.log().debug("ManifestId is missing in the MANIFEST_ROUTES table, Hence falling "
                                + "back to fetch workflowVersionId from the GLOBAL_WORKFLOW_VERSION table.");
                        return retrieveWorkflowVersionData(redisClient, workflowVersionKey);
                    }
                    var wfVersionKey = workflowVersionKey.split(":", 2)[1];
                    return routeManager.getRouteFQNForAppManifest(appName, manifestId, wfVersionKey)
                            .flatMap(workflowVersionId -> {
                                contextRx.log().debug("WorkflowVersionId from the MANIFEST_ROUTES table is: "
                                        + workflowVersionId);
                                if (workflowVersionId.isEmpty()) {
                                    return retrieveWorkflowVersionData(redisClient, workflowVersionKey);
                                }
                                contextRx.log().debug("RebuildFlag is not supported by MANIFEST_ROUTES table, "
                                        + "Hence adding false to skip the check rebuild functionality.");
                                return Single.just(Map.of(workflowVersionKey, workflowVersionId,
                                        REDIS_REBUILD_FLAG, "false"));
                            });
                })
                .onErrorResumeNext(err -> {
                    contextRx.log().warn("WorkflowVersionId not found in MANIFEST_ROUTES table. "
                            + "Checking into %s table", REDIS_WORKFLOW_VERSION_HASH);
                    return retrieveWorkflowVersionData(redisClient, workflowVersionKey);
                });
    }

    /**
     * Retrieves workflow version data from Redis for the given workflow version key.
     *
     * @param redisClient         the Redis client used to interact with the Redis cache
     * @param workflowVersionKey  the key for which the workflow version and rebuild flag are to be retrieved
     * @return a {@link Single} emitting a {@link Map} containing:
     *         <ul>
     *           <li>{@code workflowVersionKey} mapped to its workflow version value (if found)</li>
     *           <li>{@code REDIS_REBUILD_FLAG} mapped to its associated value</li>
     *         </ul>
     */
    private static Single<Map<String, String>> retrieveWorkflowVersionData(
            RedisClient redisClient, String workflowVersionKey) {
        return redisClient.rxGetMultiHashFieldValue(REDIS_WORKFLOW_VERSION_HASH,
                List.of(workflowVersionKey, REDIS_REBUILD_FLAG));
    }

    /**
     * Gets the redis key map with contextual owner, if that fails, then prometheus company.
     *
     * @param redisClient        Access to redis
     * @param objectType         Object type data
     * @param contextualOwner    caller company
     * @param workflowVersionKey original key to use for contextual owner
     * @return Pair of workflow version key and redis result map
     */
    private static Single<Pair<String, Map<String, String>>> getWorkflowRedisResults(DnpContextRx context,
            RedisClient redisClient, String objectType, String contextualOwner, String workflowVersionKey) {
        String workflowPrometheusKey = String.join(":", PROMETHEUS_OWNER_ID, objectType);
        return getWorkflowVersion(context, redisClient, workflowVersionKey, contextualOwner)
                .flatMap(redisMap -> StringUtils.isEmpty(redisMap.get(workflowVersionKey))
                        && !StringUtils.equals(PROMETHEUS_OWNER_ID, contextualOwner)
                        ? redisClient.rxGetMultiHashFieldValue(REDIS_WORKFLOW_VERSION_HASH,
                            List.of(workflowPrometheusKey, REDIS_REBUILD_FLAG))
                            .map(redisMapPrometheus -> Pair.of(workflowPrometheusKey, redisMapPrometheus))
                        : Single.just(Pair.of(workflowVersionKey, redisMap)));
    }

    /**
     * Populate transition information from the Begin state, save the first state on the object.
     *
     * @param json              object being saved
     * @param newObject         object being saved
     * @param context           Context for making requests
     * @param condition         populated with information used for a transition
     * @param workflowVersionId workflow version guid
     * @param redisClient       redis client
     * @param subWorkflowId     subWorkflowId
     * @param workflowData      workflow data blob
     * @return updated Json string with the first state
     */
    private static Single<String> populateFirstTransition(String json,
                                                          JsonObject newObject,
                                                          DnpContextRx context,
                                                          CommonConditionV1 condition,
                                                          String workflowVersionId,
                                                          RedisClient redisClient,
                                                          String subWorkflowId, WorkflowData workflowData) {
        context.log().debug("Workflow was found in cache, proceeding with workflow processing for "
                + newObject.getString(JsonAttributes.CONTEXTUAL_OWNER_ID) + ":"
                + newObject.getString(JsonAttributes.OBJECT_TYPE)
                + ", subType: " + newObject.getString(JsonAttributes.SUB_TYPE));
        return getFirstStateInWorkflow(context, json, newObject, condition, workflowVersionId, redisClient,
                subWorkflowId, workflowData)
                .flatMap(response -> {
                    if (response.size() == 1) {
                        return populateStartingState_oneState(context, newObject, condition, response.get(0));
                    } else if (response.size() > 1) {
                        return populateStartingState_multipleStates(context, newObject, condition, response,
                                workflowVersionId, subWorkflowId, redisClient);
                    } else {
                        return Single.just(newObject.encode().get());
                    }
                });
    }

    /**
     * Populates the starting state on the json when there is only one return from get next state.
     *
     * @param context       - dnp context
     * @param newObject     - new object to be inserted into tldb
     * @param condition     - populated with information used for a transition
     * @param startingState - starting state
     * @return updated json payload with starting state
     */
    private static Single<String> populateStartingState_oneState(DnpContextRx context,
                                                                 JsonObject newObject,
                                                                 CommonConditionV1 condition,
                                                                 WorkflowUtils.WorkflowState startingState) {
        context.log().debug("NextStateBaseState: " + startingState.getBaseState());
        context.log().debug("NextStateSubState: " + startingState.getSubState());
        if (StringUtils.isEmpty(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))
                || (StringUtils.equals(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                startingState.getBaseState())
                && !isSubStateChanged(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                startingState.getSubState()))) {
            populateConditionAndObject(newObject, condition, startingState);
            return Single.just(newObject.encode().get());
        } else {
            return Single.error(new ValidationException(getInvalidTransitionError(
                    BEGIN_STATE, null,
                    newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                    newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                    newObject.getString(JsonAttributes.OBJECT_TYPE))));
        }
    }

    /**
     * Populates the condition and newObject with starting state to be inserted into tldb and redis.
     *
     * @param newObject - object to be inserted into databases
     * @param condition - information used for a transition
     * @param startingState - starting state
     */
    private static void populateConditionAndObject(JsonObject newObject, CommonConditionV1 condition,
                                                   WorkflowUtils.WorkflowState startingState) {
        condition.setId(newObject.getString(JsonAttributes.ID));
        condition.getData().withToState(new WorkflowState()
                .withBaseState(startingState.getBaseState())
                .withSubState(startingState.getSubState()));
        if (StringUtils.isNotBlank(condition.getData().getToState().getBaseState())) {
            newObject.put(JsonAttributes.WORKFLOW_BASE_STATE, condition.getData().getToState().getBaseState());
        }
        if (StringUtils.isNotBlank(condition.getData().getToState().getSubState())) {
            newObject.put(JsonAttributes.WORKFLOW_SUB_STATE, condition.getData().getToState().getSubState());
        }
    }

    /**
     * Retrieves the default starting {@link WorkflowUtils.WorkflowState}, which includes both the base state
     * and its corresponding default substate (if any), for the given workflow context.
     *
     * @param context           the reactive context carrying request-related metadata
     * @param workflowVersionId the version ID of the workflow
     * @param subWorkflowId     the ID of the sub-workflow (optional, can be null or empty)
     * @param redisClient       the Redis client used to fetch workflow metadata
     * @return a {@code Single} emitting the default starting {@link WorkflowUtils.WorkflowState},
     *         or an error if configuration issues are found
     */
    public static Single<WorkflowUtils.WorkflowState> getDefaultStartingBaseAndSubState(
            DnpContextRx context, String workflowVersionId, String subWorkflowId, RedisClient redisClient) {

        return getWorkflowData(context, subWorkflowId, workflowVersionId, redisClient)
                .flatMap(workflow -> getDefaultBaseState(workflow)
                        .flatMap(baseStateList -> getDefaultSubState(workflow, baseStateList)));
    }

    /**
     * Determines and returns the default starting base state from the given {@link WorkflowData}.
     * @param workflowData the workflow definition containing workflow data from redis
     * @return a {@code Single} emitting the default {@link WorkflowUtils.WorkflowState} if found,
     *         {@code null} if not configured, or an error if multiple defaults exist
     */
    private static Single<List<WorkflowUtils.WorkflowState>> getDefaultBaseState(WorkflowData workflowData) {
        List<WorkflowData.Transition> matchingTransitions = Optional.ofNullable(workflowData.getTransitions())
                .orElse(Collections.emptyList()).stream()
                .filter(transition -> transition.fromBaseState.equals(BEGIN_STATE))
                .collect(Collectors.toList());

        if (matchingTransitions.isEmpty()) {
            return Single.error(new ValidationException(BEGIN_TRANSITION_NOT_FOUND));
        }

        if (matchingTransitions.size() == 1) {
            WorkflowData.Transition transition = matchingTransitions.get(0);
            var baseWorkflowState = List.of(
                    new WorkflowUtils.WorkflowState(transition.toBaseState, transition.displayName));
            return Single.just(baseWorkflowState);
        }

        List<WorkflowUtils.WorkflowState> defaultStates = matchingTransitions.stream()
                .filter(transition -> transition.isDefault)
                .map(transition ->
                        new WorkflowUtils.WorkflowState(transition.toBaseState, transition.displayName))
                .collect(Collectors.toList());

        if (defaultStates.size() == 1) {
            return Single.just(List.of(defaultStates.get(0)));
        }
        if (defaultStates.isEmpty()) {
            var baseWorkflowStateList = matchingTransitions.stream()
                    .map(transition -> new WorkflowUtils.WorkflowState(
                            transition.toBaseState, transition.displayName))
                    .collect(Collectors.toList());
            return Single.just(baseWorkflowStateList);
        }
        return Single.error(new ValidationException(MULTIPLE_STARTING_DEFAULT_BASE_STATES));
    }

    /**
     * Converts a given base state and its corresponding substate into a {@link WorkflowUtils.WorkflowState} object.
     *
     * @param baseState the base state object containing base state information
     * @param subState the substate object containing substate information, can be {@code null}
     * @return a new instance of {@link WorkflowUtils.WorkflowState} representing the combined state
     *         of the base state and its substate, or just the base state if the substate is {@code null}
     */
    private static WorkflowUtils.WorkflowState buildWorkflowState(WorkflowUtils.WorkflowState baseState,
                                                               SubWorkflowData.SubState subState) {
        String subStateName = (subState != null) ? subState.subStateName : null;
        String subStateDisplayName = (subState != null) ? subState.displayName : null;

        return new WorkflowUtils.WorkflowState(baseState.getBaseState(), subStateName,
                baseState.getBaseStateDisplayName(),subStateDisplayName
        );
    }

    /**
     * Checks if the given substate, paired with its corresponding base state, is marked as
     * the default starting substate.
     *
     * @param baseSubState a {@link Pair} containing the {@link WorkflowUtils.WorkflowState} (base state)
     *                     and the associated {@link SubWorkflowData.SubState} (substate).
     * @return {@code true} if the substate is marked as a default starting substate, {@code false} otherwise.
     */
    private static boolean isDefaultStartingSubState(Pair<WorkflowUtils.WorkflowState,
            SubWorkflowData.SubState> baseSubState) {
        return Objects.nonNull(baseSubState.getRight().isDefaultStartingSubState)
                && baseSubState.getRight().isDefaultStartingSubState;
    }

    /**
     * Determines if the given substate is a starting substate for the specified base state.
     *
     * @param baseState the {@link WorkflowUtils.WorkflowState} representing the base state.
     * @param subState  the {@link SubWorkflowData.SubState} representing the substate to be checked.
     * @return {@code true} if the substate is marked as a starting substate and belongs to the specified base state,
     *         {@code false} otherwise.
     */
    private static boolean isStartingSubState(WorkflowUtils.WorkflowState baseState,
                                              SubWorkflowData.SubState subState) {
        return Objects.nonNull(subState.startingSubState)
                && subState.startingSubState && subState.baseStateName.equals(baseState.getBaseState());
    }

    /**
     * Retrieves the default starting substate associated with the given base state
     * from the provided {@link WorkflowData}.
     * @param workflowData the workflow data containing the workflow data from redis
     * @param baseStateList    the base state for which the default substate is to be found
     * @return a {@code Single} emitting the resolved {@link WorkflowUtils.WorkflowState} including substate,
     *         or an error if the substate configuration is invalid or ambiguous
     */
    private static Single<WorkflowUtils.WorkflowState> getDefaultSubState(
            WorkflowData workflowData, List<WorkflowUtils.WorkflowState> baseStateList) {

        List<SubWorkflowData.SubState> subStates = Optional.ofNullable(workflowData.getSubWorkflow())
                .map(SubWorkflowData::getSubStates)
                .orElse(null);

        if (subStates == null) {
            return baseStateList.size() == 1
                    ? Single.just(buildWorkflowState(baseStateList.get(0), new SubWorkflowData.SubState()))
                    : Single.error(new ValidationException(MULTIPLE_STARTING_STATES));
        }

        var baseStateSubStatePair = subStates.stream()
                .flatMap(subState -> baseStateList.stream()
                        .filter(baseState -> isStartingSubState(baseState, subState))
                        .map(baseState -> Pair.of(baseState, subState))
                )
                .collect(Collectors.toList());

        if (baseStateSubStatePair.size() == 1) {
            var baseSubObj = baseStateSubStatePair.get(0);
            return Single.just(buildWorkflowState(baseSubObj.getLeft(), baseSubObj.getRight()));
        }

        if (baseStateSubStatePair.isEmpty()) {
            boolean hasMatchingSubStates = subStates.stream()
                    .anyMatch(sub -> baseStateList.stream()
                            .anyMatch(base -> sub.baseStateName.equals(base.getBaseState())));
            if (hasMatchingSubStates) {
                return Single.error(new ValidationException(STARTING_SUB_STATE_NOT_SET));
            }
            if (baseStateList.size() > 1) {
                return Single.error(new ValidationException(MULTIPLE_STARTING_STATES));
            }
            var baseState = baseStateList.get(0);
            var defaultBaseSubState = new WorkflowUtils.WorkflowState(baseState.getBaseState(), null,
                    baseState.getBaseStateDisplayName(), null);
            return Single.just(defaultBaseSubState);
        }

        List<WorkflowUtils.WorkflowState> defaultSubState = baseStateSubStatePair.stream()
                .filter(WorldviewWorkflowHelper::isDefaultStartingSubState)
                .map(baseSubState ->
                        buildWorkflowState(baseSubState.getLeft(), baseSubState.getRight()))
                .collect(Collectors.toList());

        return defaultSubState.size() == 1
                ? Single.just(defaultSubState.get(0))
                : Single.error(new ValidationException(defaultSubState.isEmpty()
                        ? STARTING_DEFAULT_BASE_STATES_DOESNT_HAVE_SUB_STATE
                        : MULTIPLE_STARTING_SUB_STATES
        ));
    }

    /**
     * Populates the starting state on the json when there are multiple entries returned from get next state.
     *
     * @param context        - dnp context
     * @param newObject      - new object to be inserted into tldb
     * @param condition      - populated with information used for a transition
     * @param possibleStartingStates - possible starting states
     * @return updated json payload with starting state
     */
    protected static Single<String> populateStartingState_multipleStates(
            DnpContextRx context, JsonObject newObject, CommonConditionV1 condition,
            List<WorkflowUtils.WorkflowState> possibleStartingStates, String workflowVersionId, String subWorkflowId,
            RedisClient redisClient) {
        context.log().trace("Multiple starting states found, seeing if object's state match a starting state.");
        Optional<WorkflowUtils.WorkflowState> startingState = possibleStartingStates.stream()
                .filter(possibleNextState ->
                        StringUtils.equals(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                                possibleNextState.getBaseState())
                                && !isSubStateChanged(newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                                possibleNextState.getSubState())).findAny();
        if (StringUtils.isEmpty(newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE))) {
            return getDefaultStartingBaseAndSubState(context, workflowVersionId, subWorkflowId, redisClient)
                    .flatMap(baseSubState -> {
                        if (Objects.nonNull(baseSubState.getBaseState()) && !baseSubState.getBaseState().isEmpty()) {
                            populateConditionAndObject(newObject, condition, baseSubState);
                            return Single.just(newObject.encode().get());
                        }
                        return Single.error(new ValidationException(MULTIPLE_STARTING_STATES));
                    });
        } else if (startingState.isPresent()) {
            context.log().debug("NextStateBaseState: " + startingState.get().getBaseState()
                    + ", NextStateSubState: " + startingState.get().getSubState());
            populateConditionAndObject(newObject, condition, startingState.get());
            return Single.just(newObject.encode().get());
        } else {
            return Single.error(new ValidationException(getInvalidTransitionError(
                    BEGIN_STATE, null,
                    newObject.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                    newObject.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                    newObject.getString(JsonAttributes.OBJECT_TYPE))));
        }
    }

    /**
     * Gets the first transitioned state in the workflow.
     *
     * @param context    - dnp context
     * @param json       - json representation of the object
     * @param jsonObject - json object
     * @param condition  - common condition
     * @param workflowVersionId - workflow version guid
     * @param redisClient - redis client
     * @param subWorkflowId - subWorkflowId
     * @param workflowData - workflow blob
     * @return Single of WorkflowManagerGetNextWorkflowStateTransitionsResponseV1
     */
    private static Single<List<WorkflowUtils.WorkflowState>> getFirstStateInWorkflow(
            DnpContextRx context, String json, JsonObject jsonObject, CommonConditionV1 condition,
            String workflowVersionId, RedisClient redisClient, String subWorkflowId, WorkflowData workflowData) {

        condition.withId(jsonObject.getString(KEY))
                .withData(new Data()
                        .withObjectType(jsonObject.getString(JsonAttributes.OBJECT_TYPE))
                        .withPayloadRef(json)
                        .withFromState(new WorkflowState().withBaseState(BEGIN_STATE))
                        .withToState(new WorkflowState()));

        return getNextStatesInWorkflowFromRedis(context, subWorkflowId,
                BEGIN_STATE, null, workflowVersionId, redisClient, workflowData);
    }

    /**
     * Gets the subWorkflow id from the appropriate directory cache.
     *
     * @param context     - dnp context rx
     * @param redisClient - redis client
     * @param objectType  - json object being transitioned
     * @param isCustomSolution  - flag for custom or base solution
     * @return subWorkflowId
     */
    private static Single<String> checkWorkflowDirectoryTablesWithOldKeys(
            DnpContextRx context, RedisClient redisClient, String objectType, boolean isCustomSolution) {
        String tableName = isCustomSolution
                ? String.join(":", REDIS_SUB_WORKFLOW_DIRECTORY_HASH,
                context.headers().event().contextualOwner())
                : String.join(":", REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID);
        context.log().debug("Checking for subWorkflowId in table: {} for objectType: {}", tableName, objectType);
        if (isCustomSolution) {
            return getSubWorkflowIdFromCompanyTableAndRebuildFlag(context, redisClient, objectType, tableName);
        } else {
            return redisClient.rxGetMultiHashFieldValue(tableName, List.of(objectType, REDIS_REBUILD_FLAG))
                    .flatMap(workflowDirectoryRedisMap -> {
                        context.log().debug("Checking rebuild flag on subWorkflow directory");
                        return checkRebuildFlagFromPrometheus(context, workflowDirectoryRedisMap,
                                WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2, objectType);
                    });
        }
    }

    /**
     * Fetches rebuild flag from prometheus directory, and the sub workflow ID from the indicated directory table.
     *
     * @param context     DNP Context
     * @param redisClient Access to Redis
     * @param key         Identifier to obtain sub workflow ID from redis
     * @param tableName   Which redis table to access (based on company)
     * @return Sub workflow ID or empty string if not found.
     */
    private static Single<String> getSubWorkflowIdFromCompanyTableAndRebuildFlag(
            DnpContextRx context, RedisClient redisClient, String key, String tableName) {
        return redisClient.rxGetMultiHashFieldValue(
                String.join(":", REDIS_SUB_WORKFLOW_DIRECTORY_HASH, PROMETHEUS_OWNER_ID),
                        List.of(REDIS_REBUILD_FLAG))
                .flatMap(workflowDirectoryRedisMap -> {
                    context.log().debug("Checking rebuild flag on subWorkflow directory");
                    return checkRebuildFlagFromPrometheus(
                            context, workflowDirectoryRedisMap, WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2, key);
                })
                .flatMap(emptyString -> redisClient.rxGetHashFieldValue(tableName, key))
                .onErrorResumeNext(err -> Single.just(""));
    }

    /**
     * Checks if the redis table being read is being rebuilt.
     *
     * @param redisMap          map returned from multiHashfield read
     * @param subKey            key to value to be returned if the redis table is not being rebuilt.
     * @return Single String of value read from the redis map
     */
    private static Single<String> checkRebuildFlagForMap(DnpContextRx context, Map<String, String> redisMap,
                                                         String rebuildMessage, String subKey) {
        switch (redisMap.get(REDIS_REBUILD_FLAG)) {
            case "true":
                return Single.error(new WorkflowProcessingException("Workflow Processing Suspended"));
            case "false":
                return pullWorkflowDataFromRedisMap(subKey, redisMap);
            default:
                return sendCacheRebuildMessage(context, rebuildMessage);
        }
    }

    /**
     * Checks if the redis table being read is being rebuilt.
     *
     * @param redisMap          map returned from multiHashfield read
     * @param subKey            key to value to be returned if the redis table is not being rebuilt.
     * @return Single String of value read from the redis map
     */
    private static Single<String> checkRebuildFlagFromPrometheus(DnpContextRx context, Map<String, String> redisMap,
                                                                 String rebuildMessage, String subKey) {
        switch (redisMap.get(REDIS_REBUILD_FLAG)) {
            case "true":
                return Single.error(new WorkflowProcessingException("Workflow Processing Suspended"));
            case "false":
                return Single.just(redisMap.getOrDefault(subKey, ""));
            default:
                return sendCacheRebuildMessage(context, rebuildMessage);
        }
    }

    /**
     * Checks the map returned from the redis read for the provided key.
     *
     * @param subKey    key to workflow data
     * @param redisMap  map of workflow data
     * @return String value retrieved from map
     */
    public static Single<String> pullWorkflowDataFromRedisMap(String subKey, Map<String, String> redisMap) {
        String workflowData = redisMap.get(subKey);
        return StringUtils.isEmpty(workflowData)
                ? Single.error(new KeyNotFoundException("Workflow data not found for key: " + subKey))
                : Single.just(workflowData);
    }

    /**
     * Gets the next states in the workflow. (replace above method with this new one to use redis)
     *
     * @param context - dnp context
     * @param subWorkflowId - subWorkflow id
     * @param baseState - base state
     * @param subState - sub state
     * @param workflowVersionId - workflow version guid
     * @param redisClient - redis client
     * @param workflowData - workflow data blob
     * @return list of possible next state transitions
     */
    public static Single<List<WorkflowUtils.WorkflowState>> getNextStatesInWorkflowFromRedis(
            DnpContextRx context, String subWorkflowId, String baseState, String subState, String workflowVersionId,
            RedisClient redisClient, WorkflowData workflowData) {
        return getWorkflowData(context, subWorkflowId, workflowVersionId, redisClient)
                .flatMap(workflow -> {
                    workflowData.setObjectTypeId(workflow.getObjectTypeId());
                    workflowData.setBaseWorkflowId(workflow.getBaseWorkflowId());
                    workflowData.setApplicationId(workflow.getApplicationId());
                    workflowData.setDescription(workflow.getDescription());
                    workflowData.setBaseStates(workflow.getBaseStates());
                    workflowData.setTransitions(workflow.getTransitions());
                    workflowData.setSubWorkflow(workflow.getSubWorkflow());
                    return getNextStatesInWorkflow(context, subWorkflowId, baseState, subState, workflow);
                });
    }

    /**
     * Gets the next states in the workflow from provided workflow blob.
     *
     * @param context      - dnp context
     * @param workflowId   - type of workflow and id or just subWorkflowId
     * @param baseState    - base state
     * @param subState     - sub state
     * @param workflow     - full workflow information
     * @return List of possible next states
     */
    public static Single<List<WorkflowUtils.WorkflowState>> getNextStatesInWorkflow(
            DnpContextRx context, String workflowId, String baseState, String subState, WorkflowData workflow) {
        WorkflowUtils.WorkflowState currentState = new WorkflowUtils.WorkflowState(baseState, subState, null, null);
        return WorkflowUtils.getNextStates(context, workflow, currentState, context.headers().event().contextualOwner())
                .flatMap(nextStates -> {
                    if (!nextStates.isEmpty() || StringUtils.isEmpty(workflowId)
                            || StringUtils.contains(workflowId, WORKFLOW_DIRECTORY_BASE_WORKFLOW)
                            || StringUtils.contains(workflowId, WORKFLOW_DIRECTORY_NONE)
                            || StringUtils.equals(PROMETHEUS_OWNER_ID, context.headers().event().contextualOwner())) {
                        return Single.just(nextStates);
                    } else {
                        return WorkflowUtils.getNextStates(context, workflow, currentState, PROMETHEUS_OWNER_ID);
                    }
                });
    }

    /**
     * Gets the workflow data from redis.
     *
     * @param context - dnp context rx
     * @param workflow - workflow type and id, or just subWorkflowId
     * @param workflowVersionId - workflow version guid
     * @param redisClient - redis client
     * @return Single of Workflow
     */
    public static Single<WorkflowData> getWorkflowData(DnpContextRx context, String workflow,
                                                        String workflowVersionId, RedisClient redisClient) {

        return getBaseWorkflowData(context, workflowVersionId, redisClient)
                .flatMap(workflowBlob -> Single.just(Json.decodeValue(workflowBlob, WorkflowData.class)))
                .flatMap(workflowData -> {
                    if (StringUtils.isEmpty(workflow)
                            || StringUtils.contains(workflow, WORKFLOW_DIRECTORY_KEY_NOT_FOUND)
                            || StringUtils.contains(workflow, WORKFLOW_DIRECTORY_BASE_WORKFLOW)
                            || StringUtils.contains(workflow, WORKFLOW_DIRECTORY_NONE)) {
                        return Single.just(workflowData);
                    } else {
                        return getSubWorkflowData(context, workflow, redisClient)
                                .flatMap(subWorkflowBlob -> Single.just(workflowData.withSubWorkflow(Json
                                        .decodeValue(subWorkflowBlob, SubWorkflowData.class))));
                    }
                });
    }

    /**
     * Sends an event to reload a workflow in the Workflow Manager after a delay.
     *
     * <p>This method first logs the event trigger, updates the cache to mark the workflow as "IN_PROGRESS",
     * and then sends an event to reload the workflow using the transport mechanism. If the event response
     * is valid, it returns the response; otherwise, it throws an error.</p>
     *
     * @param context The {@link DnpContextRx} containing the execution context and logging.
     * @param request The {@link WorkflowManagerRepopulateWorkflowRequestDataV1} containing workflow details.
     * @return A {@link Single} emitting {@link WorkflowManagerActionRetrieveWorkflowResponseV5} on success,
     *         or an error if the event response is null or invalid.
     */
    private static Single<WorkflowManagerActionRetrieveWorkflowResponseV5> sendEventReloadWorkflow(
            DnpContextRx context, RedisClient redisClient, WorkflowManagerRepopulateWorkflowRequestDataV1 request) {
        context.log().debug("SendEventReloadWorkflow called.");
        String workflowVersionId = request.getData().getWorkflowVersionId();
        String subWorkflowId = request.getData().getSubWorkflowId();
        var workflowId = workflowVersionId == null ? subWorkflowId : workflowVersionId;
        return redisClient.setKeyWithExpiry(
                REDIS_KEY_PRE_RELOAD + workflowId, EXPIRY_TIME, IN_PROGRESS, context.log())
                        .flatMap(resp -> context.transport().events()
                                .send(WORKFLOW_RELOAD_WORKFLOW_EVENT_V1, WORKFLOW_MANAGER_APP_NAME, request,
                                        WorkflowManagerActionRetrieveWorkflowResponseV5.class));
    }

    /**
     * Verifies if an entry is present in the cache and determines the next action.
     *
     * <p>This method checks whether the workflow version ID or sub-workflow ID exists in the cache.
     * If the cache entry is found with a status of "DONE" or "FAILURE", it stops further execution.
     * If no entry is found, it retries up to three times with a 10-second interval.
     * If no valid status is found after retries, it defaults to "retry".</p>
     *
     * @param context The {@link DnpContextRx} containing the execution context and logging.
     * @param request The {@link WorkflowManagerRepopulateWorkflowRequestDataV1} containing workflow details.
     * @return A {@link Single} emitting:
     *         - "retry" if the cache entry is not found after retries.
     *         - "fail" if the cache entry is marked as "FAILURE".
     *         - "continue" if the cache entry is marked as "DONE".
     */
    protected static Single<String> verifyEntryInCache(DnpContextRx context, RedisClient redisClient,
                                                       WorkflowManagerRepopulateWorkflowRequestDataV1 request) {

        String workflowVersionId = request.getData().getWorkflowVersionId();
        String subWorkflowId = request.getData().getSubWorkflowId();
        var workflowId = workflowVersionId != null ? workflowVersionId : subWorkflowId;
        return Single.defer(() -> redisClient.rxGetKey(REDIS_KEY_PRE_RELOAD + workflowId, context.log())
                        .flatMap(value -> {
                            context.log().debug("Redis value for " + REDIS_KEY_PRE_RELOAD + workflowId
                                    + " is " + value);
                            switch (StringUtils.defaultIfEmpty(value, "")) {
                                case "":
                                    return Single.just(RETRY);
                                case FAILURE:
                                    return Single.just(FAIL);
                                case DONE:
                                    return Single.just(CONTINUE);
                                case IN_PROGRESS:
                                    return Single.error(new RuntimeException("Retry due to IN_PROGRESS"));
                                default:
                                    return Single.error(new RuntimeException("Retry due to unexpected value"));
                            }
                        }))
                .retryWhen(errors ->
                        errors.flatMap(error -> {
                            if (error instanceof KeyNotFoundException) {
                                return Flowable.error(new KeyNotFoundException());
                            }
                            return Flowable.timer(2, TimeUnit.SECONDS);
                        }).take(2))
                .onErrorReturn(err -> {
                    if (err instanceof KeyNotFoundException) {
                        return RETRY;
                    }
                    return FAIL;
                });
    }

    /**
     * Handles scenarios where the requested key is not found in Redis.
     *
     * This method determines the appropriate action to take when a Redis key lookup fails.
     * It may involve logging the event, triggering an alternative data retrieval mechanism,
     * or inserting a default value into Redis.
     *
     * @param context      The DnpContextRx instance providing logging and transport services.
     * @param request      The request data containing workflow details for processing.
     * @param redisClient  The Redis client used for interacting with the Redis database.
     * @return             A Single emitting an appropriate response, such as an error message
     *                     or a default value, when the key is not found.
     */
    private static Single<String> handleKeyNotFound(DnpContextRx context,
                                                    WorkflowManagerRepopulateWorkflowRequestDataV1 request,
                                                    RedisClient redisClient) {

        return sendEventReloadWorkflow(context, redisClient, request)
                .flatMap(reloadWorkflowResponse -> {
                    List<BaseState> baseStates = (List<BaseState>) reloadWorkflowResponse.getData()
                            .getAdditionalProperties().getOrDefault("baseStates", Collections.emptyList());

                    var subWorkflow = reloadWorkflowResponse.getData().getAdditionalProperties()
                            .get("subWorkflow");
                    SubWorkflowInfo subWorkFlowInfo = Objects.isNull(subWorkflow)
                            ? null
                            : com.tracelink.dnp.utils.parser.Json.convertValue(subWorkflow,
                            SubWorkflowInfo.class).get();

                    var requestData = request.getData();
                    var wfVersionId = requestData.getWorkflowVersionId();
                    var subWFId = requestData.getSubWorkflowId();

                    var workflowId = wfVersionId != null ? wfVersionId : subWFId;
                    if (baseStates.isEmpty() && subWorkFlowInfo == null) {
                        return redisClient.setKeyWithExpiry(
                                REDIS_KEY_PRE_RELOAD + workflowId, EXPIRY_TIME, FAILURE, context.log())
                                .flatMap(ignore -> Single.error(
                                        new WorkflowProcessingException("Workflow Processing Suspended")));
                    } else {
                        return redisClient.setKeyWithExpiry(
                                REDIS_KEY_PRE_RELOAD + workflowId, EXPIRY_TIME, DONE, context.log())
                                .flatMap(ignore -> processRedisLookup(context, request, redisClient));
                    }
                })
                .onErrorResumeNext(error -> {
                    var requestData = request.getData();
                    var wfVersionId = requestData.getWorkflowVersionId();
                    var subWFId = requestData.getSubWorkflowId();
                    var workflowId = wfVersionId != null ? wfVersionId : subWFId;
                    return redisClient.setKeyWithExpiry(
                            REDIS_KEY_PRE_RELOAD + workflowId, EXPIRY_TIME, FAILURE, context.log())
                            .flatMap(resp -> {
                                String errMsg = String.format("Error occurred during workflow processing: {}",
                                        error.getMessage());
                                context.log().error(errMsg, error);
                                return Single.error(
                                        new WorkflowProcessingException("Workflow Processing Suspended", error));
                            });
                });
    }

    /**
     * Performs a retry operation to get the base and subWorkflow data
     *
     * @param context      The DnpContextRx instance providing logging and transport services.
     * @param request      The request data containing necessary workflow details.
     * @param redisClient  The Redis client used to interact with the Redis database.
     * @return             A Single emitting the retrieved value from Redis,
     *                     or an appropriate error if the lookup fails.
     */
    private static Single<String> processRedisLookup(DnpContextRx context,
                                                     WorkflowManagerRepopulateWorkflowRequestDataV1 request,
                                                     RedisClient redisClient) {

        var requestData = request.getData();
        var wfVersionId = requestData.getWorkflowVersionId();
        var subWFId = requestData.getSubWorkflowId();
        if (StringUtils.isNotEmpty(wfVersionId)) {
            return redisClient.rxGetMultiHashFieldValue(REDIS_BASE_WORKFLOW_DATA_HASH,
                            List.of(wfVersionId, REDIS_REBUILD_FLAG))
                    .flatMap(workflowDirectoryRedisMap -> {
                        context.log().debug("Checking rebuild flag for workflow version {} in redis table {}",
                                wfVersionId, REDIS_BASE_WORKFLOW_DATA_HASH);
                        return checkRebuildFlagForMap(context, workflowDirectoryRedisMap,
                                WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2,
                                wfVersionId);
                    });
        }
        if (StringUtils.isNotEmpty(subWFId)) {
            return redisClient.rxGetMultiHashFieldValue(REDIS_SUB_WORKFLOW_DATA_HASH,
                            List.of(subWFId, REDIS_REBUILD_FLAG))
                    .flatMap(subWorkflowDataMap -> {
                        context.log().debug("Checking rebuild flag for subWorkflowId {} in redis table {}",
                                subWFId, REDIS_SUB_WORKFLOW_DATA_HASH);
                        return checkRebuildFlagForMap(context, subWorkflowDataMap,
                                WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2, subWFId);
                    });
        }
        return Single.error(new IllegalArgumentException("Either workflowVersionId or subWorkflowId must be present."));

    }

    /**
     * Gets the Workflow data from redis.
     *
     * @param context - dnp context
     * @param workflowVersionId - workflow version guid
     * @param redisClient - redis client
     * @return workflow data
     */
    public static Single<String> getBaseWorkflowData(DnpContextRx context,
                                                      String workflowVersionId,
                                                      RedisClient redisClient) {
        context.log().debug("Workflow version id : " + workflowVersionId);

        return redisClient.rxGetMultiHashFieldValue(REDIS_BASE_WORKFLOW_DATA_HASH,
                        List.of(workflowVersionId, REDIS_REBUILD_FLAG))
                .flatMap(workflowDirectoryRedisMap -> {
                    context.log().debug("Checking rebuild flag for workflow version {} in redis table {}",
                            workflowVersionId, REDIS_BASE_WORKFLOW_DATA_HASH);
                    return checkRebuildFlagForMap(
                            context, workflowDirectoryRedisMap, WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2,
                            workflowVersionId);
                })
                .onErrorResumeNext(e -> {
                    if (e instanceof KeyNotFoundException && e.getMessage().contains(REDIS_REBUILD_FLAG)) {
                        context.log().warn("Rebuild flag {} missing in redis for workflow version : {}; "
                                        + "triggering full rebuild",
                                REDIS_REBUILD_FLAG, workflowVersionId);
                        return sendCacheRebuildMessage(context, WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2);
                    }
                    if (e instanceof KeyNotFoundException) {
                        WorkflowManagerRepopulateWorkflowRequestDataV1 request =
                                new WorkflowManagerRepopulateWorkflowRequestDataV1().withData(
                                        new com.tracelink.dnp.pojos.workflowmanager.repopulateworkflowrequestdatav1
                                                .Data().withWorkflowVersionId(workflowVersionId));
                        return processWorkflowWithCacheCheck(context, redisClient, request);
                    }
                    context.log().error("Error Accessing Base Workflow Data for workflow version: {}",
                            workflowVersionId, e);
                    return Single.error(e);
                });
    }

    /**
     * Processes the workflow request by first checking the cache.
     * Based on the cache verification result, it either retries, proceeds with Redis lookup, or throws an exception.
     *
     * @param context The execution context used for logging and tracking.
     * @param redisClient The Redis client used for cache operations.
     * @param request The workflow repopulation request containing the workflow version ID or subworkflowId.
     * @return A {@code Single<String>} representing the processing status.
     *         - Returns the result of `handleKeyNotFound` if cache verification suggests a retry.
     *         - Returns the result of `processRedisLookup` if cache verification allows continuation.
     *         - Throws a {@code WorkflowProcessingException} if processing is suspended.
     */
    private static Single<String> processWorkflowWithCacheCheck(DnpContextRx context, RedisClient redisClient,
                                                               WorkflowManagerRepopulateWorkflowRequestDataV1 request) {

        return verifyEntryInCache(context, redisClient, request)
                .flatMap(respStatus -> {
                    context.log().debug("verifyEntryInCache return value : " + respStatus);
                    if (respStatus.equals(RETRY)) {
                        return handleKeyNotFound(context, request, redisClient);
                    } else if (respStatus.equals(CONTINUE)) {
                        return processRedisLookup(context, request, redisClient);
                    } else {
                        return Single.error(
                                new WorkflowProcessingException("Workflow Processing Suspended"));
                    }
                });
    }

    /**
     * Gets the sub workflow data from redis and puts it into the returned workflow data.
     *
     * @param context - dnp context
     * @param workflow - type of workflow and id
     * @param redisClient - redis client
     * @return sub-workflow data blob
     */
    private static Single<String> getSubWorkflowData(DnpContextRx context, String workflow,
                                                     RedisClient redisClient) {
        String subWorkflowId = workflow.contains(":") ? workflow.split(":")[1] : workflow;
        context.log().debug("subworkflowId is : " + subWorkflowId);
        return redisClient.rxGetMultiHashFieldValue(REDIS_SUB_WORKFLOW_DATA_HASH,
                        List.of(subWorkflowId, REDIS_REBUILD_FLAG))
                .flatMap(subWorkflowDataMap -> {
                    context.log().debug("Checking rebuild flag for sub-workflow id {} in redis table {}",
                            subWorkflowId, REDIS_SUB_WORKFLOW_DATA_HASH);
                    return checkRebuildFlagForMap(context, subWorkflowDataMap,
                            WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2, subWorkflowId);
                })
                .onErrorResumeNext(e -> {
                    if (e instanceof KeyNotFoundException && e.getMessage().contains(REDIS_REBUILD_FLAG)) {
                        context.log().warn("Rebuild flag {} missing in redis for Sub Workflow Id : {}; "
                                        + "triggering full rebuild",
                                REDIS_REBUILD_FLAG, subWorkflowId);
                        return sendCacheRebuildMessage(context, WORKFLOW_DATA_CACHE_REBUILD_MESSAGE_V2);
                    }
                    if (e instanceof KeyNotFoundException) {
                        WorkflowManagerRepopulateWorkflowRequestDataV1 request =
                                new WorkflowManagerRepopulateWorkflowRequestDataV1().withData(
                                        new com.tracelink.dnp.pojos.workflowmanager.repopulateworkflowrequestdatav1
                                                .Data().withSubWorkflowId(subWorkflowId));
                        return processWorkflowWithCacheCheck(context, redisClient, request);
                    }
                    context.log().error("Error Accessing Sub Workflow Data for id: {}", subWorkflowId, e);
                    return Single.error(e);
                });
    }

    @NotNull
    protected static String getPrimaryKey(JsonObject newObject) {
        return newObject.getString(SCHEMA_ID)
                + SCHEMA_CONNECTOR + newObject
                .getString(KEY);
    }

    /**
     * If an object doesn't exist, the system needs to be able to parse a Begin state.
     *
     * @return begin state json
     */
    public static String getBeginStateJson() {
        return "{\n"
                + "    \"currentBaseState\": \"Begin\"\n"
                + "}";
    }

    /**
     * Executes the condition java script snippet for custom transition.
     *
     * @param objectType       - object type
     * @param nextState        - next workflow state
     * @param currentState     - current workflow state
     * @param condition        - common condition
     * @param context          - dnp context
     * @param workflowData - workflow data blob
     * @return completable
     */
    public static Completable executeConditionJavaScript(String objectType,
                                                         WorkflowState nextState,
                                                         WorkflowState currentState,
                                                         CommonConditionV1 condition,
                                                         DnpContextRx context,
                                                         WorkflowData workflowData) {
        context.log().debug("TLDBWorkflowHelper: Starting Custom Transition Condition JS Execution.");
        return isSubStateChanged(nextState.getSubState(), currentState.getSubState())
                ? getConditionJavascriptSnippet(context, currentState, nextState, workflowData)
                .flatMapCompletable(snippets -> Completable.merge(snippets.stream().map(snippet ->
                        evaluateJavascriptCondition(cloneConditionObj(condition, objectType),
                                context, snippet)).collect(Collectors.toList())))
                : Completable.complete();
    }

    /**
     * Clones the current condition in case the condition is executing for a sub type.
     *
     * @param condition   Populated condition object for clone
     * @param objectType  sub object type if it exists, else it will be the base type
     * @return cloned common condition object with
     */
    private static CommonConditionV1 cloneConditionObj(CommonConditionV1 condition, String objectType) {
        return new CommonConditionV1().withId(condition.getId())
                .withData(new Data()
                        .withObjectType(objectType)
                        .withPayloadRef(condition.getData().getPayloadRef())
                        .withToState(new WorkflowState()
                                .withBaseState(condition.getData().getToState().getBaseState())
                                .withSubState(condition.getData().getToState().getSubState()))
                        .withFromState(new WorkflowState()
                                .withBaseState(condition.getData().getFromState().getBaseState())
                                .withSubState(condition.getData().getFromState().getSubState())));

    }

    /**
     * Checks that the result of a javascript condition succeeds.
     *
     * @param condition object being evaluated
     * @param context   DNP Context
     * @param snippet   snippet to invoke
     * @return Complete if "true", "Invalid Transition" error if "false"
     */
    private static Completable evaluateJavascriptCondition(CommonConditionV1 condition, DnpContextRx context,
                                                           CodeSnippetTypeDefinition snippet) {
        if (!StringUtils.isEmpty(snippet.getCodeSnippet())) {
            return context.javaScript().execute(snippet.getCodeSnippet(), "evaluateCondition",
                            context, condition)
                    .flatMapCompletable(result -> Boolean.parseBoolean(result)
                            ? Completable.complete()
                            : Completable.error(new ValidationException(getInvalidTransitionError(
                                    condition.getData().getFromState().getBaseState(),
                                    condition.getData().getFromState().getSubState(),
                                    condition.getData().getToState().getBaseState(),
                                    condition.getData().getToState().getSubState(),
                                    condition.getData().getObjectType()))));
        } else {
            return Completable.complete();
        }
    }


    /**
     * Checks that the result of a javascript condition succeeds.
     *
     * @param condition object being evaluated
     * @param context   DNP Context
     * @param snippet   snippet to invoke
     * @return Complete if "true", "Invalid Transition" error if "false"
     */
    private static Completable evaluateJavascriptCondition(CommonConditionV1 condition, DnpContextRx context,
                                                           SubWorkflowData.CodeSnippit snippet) {
        if (!StringUtils.isEmpty(snippet.snippit)) {
            return context.javaScript().execute(snippet.snippit, "evaluateCondition",
                            context, condition)
                    .flatMapCompletable(result -> Boolean.parseBoolean(result)
                            ? Completable.complete()
                            : Completable.error(new ValidationException(getInvalidTransitionError(
                                    condition.getData().getFromState().getBaseState(),
                                    condition.getData().getFromState().getSubState(),
                                    condition.getData().getToState().getBaseState(),
                                    condition.getData().getToState().getSubState(),
                                    condition.getData().getObjectType()))));
        } else {
            return Completable.complete();
        }
    }

    /**
     * Executes the transition action java script snippet for custom transition.
     *
     * @param condition             - common condition
     * @param context               - dnp context
     * @param subWorkflowObjectType - Base object type if there is no sub object type
     * @param workflowData          - workflow data blob
     * @param requestObject         - original object being updated
     * @return updated object, if applicable
     */
    private static Single<JsonObject> executeTransitionActionJavaScript(
            CommonConditionV1 condition, DnpContextRx context, String subWorkflowObjectType,
            WorkflowData workflowData, JsonObject requestObject) {
        context.log().debug("TLDBWorkflowHelper: Starting Custom Transition Action JS Execution.");
        String fromBaseState = condition.getData().getFromState().getBaseState();
        String fromSubState = condition.getData().getFromState().getSubState();
        String toBaseState = condition.getData().getToState().getBaseState();
        String toSubState = condition.getData().getToState().getSubState();

        CommonTransitionV1 transition = new CommonTransitionV1()
                .withId(condition.getId())
                .withData(new com.tracelink.dnp.pojos.common.transitionv1.Data()
                        .withObjectType(subWorkflowObjectType)
                        .withPayloadRef(condition.getData().getPayloadRef())
                        .withFromState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState()
                                .withBaseState(fromBaseState)
                                .withSubState(fromSubState))
                        .withToState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState()
                                .withBaseState(toBaseState)
                                .withSubState(toSubState)));
        context.log().debug("Condition Info: fromBaseState-{}, fromSubState-{}, toBaseState-{}, toSubState-{}",
                fromBaseState, fromSubState, toBaseState, toSubState);
        context.log().debug("WorkflowData blob for post transition actions: {}", workflowData);
        if (!isSubStateChanged(condition.getData().getFromState().getSubState(),
                condition.getData().getToState().getSubState())) {
            return Single.just(requestObject);
        } else {
            JsonObject potentiallyUpdatedObject = JsonObject.of(requestObject.getMap());
            return getTransitionJavascriptSnippet(context, condition, subWorkflowObjectType, workflowData,
                    new WorkflowState().withBaseState(fromBaseState).withSubState(fromSubState),
                    new WorkflowState().withBaseState(toBaseState).withSubState(toSubState))
                    .flatMapObservable(Observable::fromIterable)
                    .concatMapSingle(snippet -> executeJavaScriptTransitionAction(
                            context, potentiallyUpdatedObject, transition, snippet)
                            .flatMap(updatedObject -> {
                                if (Objects.nonNull(requestObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS))) {
                                    if (WorldviewWorkflowHelper.isTransactionWorkflowHeaderChangeInvalid(
                                            updatedObject, requestObject, null)) {
                                        return Single.error(new ValidationException(
                                                "CTPA Cannot update header fields on transaction object except "
                                                        + "'processStatus' to SUBMITTED or DONE"));
                                    }
                                    potentiallyUpdatedObject.getMap().clear();
                                    potentiallyUpdatedObject.getMap().putAll(updatedObject.getMap());
                                }
                                return Single.just(potentiallyUpdatedObject);
                            }))
                    .defaultIfEmpty(requestObject)
                    .lastOrError();
        }
    }

    /**
     * Checks that the result of a javascript post transition succeeds.
     *
     * @param context       DNP Context
     * @param transition    object being evaluated
     * @param snippet       snippet to invoke
     * @return Complete if "true", if "false" notifies the user that the event was updated in db but post action failed
     */
    private static Single<JsonObject> executeJavaScriptTransitionAction(
            DnpContextRx context, JsonObject requestPayload, CommonTransitionV1 transition,
            SubWorkflowData.CodeSnippit snippet) {
        boolean isTransaction = Objects.nonNull(requestPayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        if (!StringUtils.isEmpty(snippet.snippit)) {
            return context.javaScript().execute(
                            snippet.snippit, "triggerTransition", context, isTransaction ? requestPayload : transition)
                    .flatMap(updatedObjectJson -> isTransaction
                            ? JsonObject.fromJson(updatedObjectJson).toSingle()
                            : Single.just(requestPayload))
                    .onErrorResumeNext(err -> {
                        context.log().error("Error while executing js snippet", err);
                        return Single.error(new BadRequestException("The event saved changes to "
                                + "your object and transitioned, but "
                                + "transition snippet execution failed: " + err.getMessage(), err));
                    });
        } else {
            return Single.just(requestPayload);
        }
    }

    /**
     * Executes the CTPA for a transaction subworkflow.
     *
     * @param context context
     * @param transaction transaction
     * @param snippet snippet
     * @return TLJsonObject
     */
    public static Single<TLJsonObject> executeCustomTransitionPostAction(
            DnpContextRx context, TLJsonObject transaction, SubWorkflowData.CodeSnippit snippet) {
        if (!StringUtils.isEmpty(snippet.snippit)) {
            return context.javaScript().execute(
                    snippet.snippit, "triggerTransition", context, transaction.toString())
                    .flatMap(jsonString -> TLJsonObject.tlFromJson(jsonString).toSingle()
                            .flatMap(jsonObject -> TLJsonObject.tlMapFrom(jsonObject).toSingle())
                    .onErrorResumeNext(err -> {
                        context.log().error("Error while executing js snippet for transaction workflow for document"
                                + ": " + transaction.getString(JsonAttributes.ID), err);
                        return Single.error(new BadRequestException("Transaction Workflow encountered error executing "
                                + "CTPA js snippet for document: " + transaction.getString(JsonAttributes.ID), err));
                    }));
        } else {
            return Single.just(transaction);
        }
    }

    /**
     * Gets the condition javascript snippet.
     *
     * @param context        - dnp context
     * @param currentState - current state
     * @param nextState - next state
     * @param workflowData - workflow blob
     * @return list of code snippets for transition
     */
    private static Single<List<SubWorkflowData.CodeSnippit>> getConditionJavascriptSnippet(
            DnpContextRx context, WorkflowState currentState, WorkflowState nextState, WorkflowData workflowData) {
        context.log().trace("TLDBWorkflowHelper: Retrieving Condition JS Snippets.");
        if (workflowData.getSubWorkflow() == null) {
            return Single.just(new ArrayList<>());
        } else {
            return Observable.fromIterable(workflowData.getSubWorkflow().getCustomTransitions())
                    .filter(customTransition -> doAllFromToStatesMatch(currentState, nextState, customTransition))
                    .flatMapIterable(matchingCustomTransition -> matchingCustomTransition.customTransitionConditions)
                    .toList();
        }
    }

    /**
     * Checks a custom transition to see if all to/from base/sub states are equal. Null values are defaulted to
     * empty strings.
     *
     * @param currentState from states
     * @param nextState to states
     * @param customTransition  Transition being looked at
     * @return true if all to/from base/sub states are equal
     */
    private static boolean doAllFromToStatesMatch(
            WorkflowState currentState, WorkflowState nextState, SubWorkflowData.CustomTransition customTransition) {
        return StringUtils.equals(StringUtils.defaultString(customTransition.fromBaseState),
                StringUtils.defaultString(currentState.getBaseState()))
                && StringUtils.equals(StringUtils.defaultString(customTransition.fromSubState),
                StringUtils.defaultString(currentState.getSubState()))
                && StringUtils.equals(StringUtils.defaultString(customTransition.toBaseState),
                StringUtils.defaultString(nextState.getBaseState()))
                && StringUtils.equals(StringUtils.defaultString(customTransition.toSubState),
                StringUtils.defaultString(nextState.getSubState()));
    }

    /**
     * Gets the transition action javascript snippet.
     *
     * @param contextRx             - dnp context
     * @param condition             - common condition
     * @param subWorkflowObjectType - Base object type if there is no sub object type
     * @param workflowData          - workflow data blob
     * @param currentState          - current state
     * @param nextState             - next state
     * @return Single of WorkflowManagerGetTransitionActionsResponseV0
     */
    public static Single<List<SubWorkflowData.CodeSnippit>> getTransitionJavascriptSnippet(
            DnpContextRx contextRx, CommonConditionV1 condition, String subWorkflowObjectType,
            WorkflowData workflowData, WorkflowState currentState, WorkflowState nextState) {
        if  (StringUtils.isEmpty(workflowData.getBaseWorkflowId())) {
            WorkflowManagerGetTransitionActionsV1 request = new WorkflowManagerGetTransitionActionsV1()
                    .withData(new ActionGetTransitionActionsRequestData()
                            .withCompanyId(contextRx.headers().event().ownerId())
                            .withObjectTypeFqn(subWorkflowObjectType)
                            .withFromState(new com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv1
                                    .TransitionFromStateTypeDefinition()
                                    .withBaseStateName(condition.getData().getFromState().getBaseState()))
                            .withToState(new com.tracelink.dnp.pojos.workflowmanager.gettransitionactionsv1
                                    .TransitionToStateTypeDefinition()
                                    .withBaseStateName(condition.getData().getToState().getBaseState())));
            String solutionId = contextRx.solution().id();
            if (StringUtils.isNotEmpty(solutionId) && solutionId.length() == GUID_SIZE) {
                request.getData().setSolutionId(solutionId);
            }
            if (StringUtils.isNotBlank(condition.getData().getFromState().getSubState())) {
                request.getData().getFromState()
                        .setSubStateName(condition.getData().getFromState().getSubState());
            }
            if (StringUtils.isNotBlank(condition.getData().getToState().getSubState())) {
                request.getData().getToState().setSubStateName(condition.getData().getToState().getSubState());
            }
            contextRx.log().debug("TLDBWorkflowHelper: Retrieving Transition Action JS Snippets "
                    + "from Workflow Manager.");
            return contextRx.transport().events()
                    .send(GET_TRANSITION_JS, WORKFLOW_MANAGER_APP_NAME,
                            request, WorkflowManagerGetTransitionActionsResponseV1.class)
                    .map(response -> response.getData().getCustomTransitionActionSnippets().stream()
                            .map(snippet -> new SubWorkflowData.CodeSnippit(snippet.getCodeSnippet(),
                                    snippet.getArguments()))
                            .collect(Collectors.toList()))
                    .onErrorResumeNext(ex -> {
                        contextRx.log().error("Unable to retrieve transition action js snippet", ex);
                        return Single.error(ex);
                    });
        } else {
            contextRx.log().debug("TLDBWorkflowHelper: Retrieving Transition JS Snippets from data blob.");
            return Observable.fromIterable(workflowData.getSubWorkflow().getCustomTransitions())
                    .filter(customTransition -> doAllFromToStatesMatch(currentState, nextState, customTransition))
                    .flatMapIterable(matchingCustomTransition ->
                            matchingCustomTransition.customTransitionActions != null
                            ? matchingCustomTransition.customTransitionActions : new ArrayList<>())
                    .toList();
        }
    }

    private static Single<String> sendCacheRebuildMessage(DnpContextRx context, String rebuildMessage) {
        var rebuildCacheMessage = new WorkflowManagerRebuildCacheMessageV1()
                .withData(new com.tracelink.dnp.pojos.workflowmanager.rebuildcachemessagev1.Data());

        if (checkForRecentRebuild(context)) {
            return Single.error(new WorkflowProcessingException("Workflow rebuild already triggered, wait 30 seconds"));
        } else {
            return context.transport().messages()
                    .publishFact(rebuildMessage, rebuildCacheMessage)
                    .doOnComplete(() -> {
                        context.instanceCache().getCache().put(RECENTLY_SENT_REBUILD, true);
                        context.log().info("Cache rebuild message sent.");
                    })
                    .andThen(Single.error(new WorkflowProcessingException("Workflow Processing Suspended")));
        }
    }

    /**
     * Checks if redis tables have been rebuilt in the last 30 seconds.
     *
     * @param context   context
     * @return boolean true if already triggered, false if not.
     */
    public static boolean checkForRecentRebuild(DnpContextRx context) {
        context.instanceCache().createCache(5000L, 30L, TimeUnit.SECONDS);
        Boolean alreadyTriggeredRebuild = (Boolean) context.instanceCache().getCache()
                .get(RECENTLY_SENT_REBUILD);
        return !Objects.isNull(alreadyTriggeredRebuild) && alreadyTriggeredRebuild;
    }

    /**
     * Increments the custom metric for number of workflows processed.
     *
     * @param context                DNP context
     * @param objectType             Object type for the workflow
     * @param succeeded              If the workflow processed successfully or not.
     * @param error                  potential error
     * @param workflowProcessingType workflow processing type (Interactive or message flow)
     */
    private static void incrementWorkflowProcessCounter(DnpContextRx context, String objectType, boolean succeeded,
                                                        Throwable error, String workflowProcessingType) {
        context.metric().counter(WorldviewWorkflowHelper.class, "workflowItemsProcessed",
                List.of(Pair.of("workflowSucceeded", Boolean.toString(succeeded)),
                        Pair.of("workflowUser", context.headers().event().userEmail()),
                        Pair.of("workflowObjectType", objectType),
                        Pair.of("workflowType", workflowProcessingType))).increment();
        if (Objects.nonNull(error)) {
            context.metric().counter(CommonTransitionV1.class, "transitionErrorCount",
                    List.of(Pair.of("workflowType", workflowProcessingType),
                            Pair.of("workflowObjectType", objectType),
                            Pair.of("error", getErrorType(error)))).increment();
        }
    }

    /**
     * Puts an error into one of three cases for metrics purposes.
     *
     * @param error Error that occurred during workflow processing.
     * @return Type of error that occurred.
     */
    public static String getErrorType(Throwable error) {
        if (error.getMessage().contains(INVALID_TRANSITION)) {
            return "INVALID_TRANSITION";
        } else if (error.getMessage().startsWith("The event saved changes to")) {
            return "TRANSITION_HANDLER_ERROR";
        } else {
            return "ERROR_OTHER";
        }
    }

    /**
     * The type Bulk operation helper.
     */
    public static class BulkOperationHelper {
        private List<String> modifiedJsons;
        private boolean bypassWorkflow;
        private Map<String, CommonConditionV1> conditionMap = new HashMap<>();
        private List<String> errorList;
        private List<String> badRequestErrorList;
        private RedisClient redisClient;
        private TLDBClientRxImpl tldbClient;
        private Map<FactGenerator.Action, List<String>> jsonMap;
        private Map<String, WorkflowData> workflowDataMap;

        /**
         * Instantiates a new Bulk operation helper.
         *
         * @param modifiedJsons  A list of jsons, each json represents one record to insert.
         * @param bypassWorkflow set to true to ignore workflow-related calls if workflow isn't necessary
         * @param errorList      List of errors that occur during operation
         * @param redisClient    the redis client
         * @param workflowDataMap map of object type to workflow data
         */
        public BulkOperationHelper(List<String> modifiedJsons, boolean bypassWorkflow,
                                   List<String> errorList,
                                   RedisClient redisClient,
                                   Map<String, WorkflowData> workflowDataMap) {
            this.modifiedJsons = modifiedJsons;
            this.bypassWorkflow = bypassWorkflow;
            this.errorList = errorList;
            this.redisClient = redisClient;
            this.conditionMap = buildConditionMap(modifiedJsons);
            this.workflowDataMap = workflowDataMap;
        }

        /**
         * Instantiates a new Bulk operation helper.
         *
         * @param modifiedJsons       A list of jsons, each json represents one record to insert.
         * @param bypassWorkflow      set to true to ignore workflow-related calls if workflow isn't necessary
         * @param errorList           List of errors that occur during operation
         * @param badRequestErrorList List of bad request errors that occur during operation
         * @param redisClient         the redis client
         * @param workflowDataMap     map of object type to workflow data
         */
        public BulkOperationHelper(List<String> modifiedJsons, boolean bypassWorkflow,
                                   List<String> errorList,
                                   List<String> badRequestErrorList,
                                   RedisClient redisClient,
                                   Map<String, WorkflowData> workflowDataMap) {
            this.modifiedJsons = modifiedJsons;
            this.bypassWorkflow = bypassWorkflow;
            this.errorList = errorList;
            this.badRequestErrorList = badRequestErrorList;
            this.redisClient = redisClient;
            this.conditionMap = buildConditionMap(modifiedJsons);
            this.workflowDataMap = workflowDataMap;
        }

        /**
         * Instantiates a new Bulk operation helper.
         *
         * @param jsonMap        A map of actions and list of jsons.
         * @param bypassWorkflow set to true to ignore workflow-related calls if workflow isn't necessary
         * @param errorList      List of errors that occur during operation
         * @param redisClient    the redis client
         */
        public BulkOperationHelper(Map<FactGenerator.Action, List<String>> jsonMap, boolean bypassWorkflow,
                                   List<String> errorList,
                                   RedisClient redisClient) {
            this.jsonMap = jsonMap;
            this.bypassWorkflow = bypassWorkflow;
            this.errorList = errorList;
            this.redisClient = redisClient;
            this.conditionMap = buildConditionMap(getBatchWriteWorkflowJsons(jsonMap));
        }

        /**
         * Instantiates a new Bulk operation helper.
         *
         * @param jsonMap        A map of actions and list of jsons.
         * @param bypassWorkflow set to true to ignore workflow-related calls if workflow isn't necessary
         * @param errorList      List of errors that occur during operation
         * @param badRequestErrorList      List of bad request errors that occur during operation
         * @param redisClient    the redis client
         * @param workflowDataMap     map of object type to workflow data
         */
        public BulkOperationHelper(Map<FactGenerator.Action, List<String>> jsonMap, boolean bypassWorkflow,
                                   List<String> errorList, List<String> badRequestErrorList, RedisClient redisClient,
                                   Map<String, WorkflowData> workflowDataMap) {
            this.jsonMap = jsonMap;
            this.bypassWorkflow = bypassWorkflow;
            this.errorList = errorList;
            this.badRequestErrorList = badRequestErrorList;
            this.redisClient = redisClient;
            this.conditionMap = buildConditionMap(getBatchWriteWorkflowJsons(jsonMap));
            this.workflowDataMap = workflowDataMap;
        }

        private List<String> getBatchWriteWorkflowJsons(Map<FactGenerator.Action, List<String>> jsonMap) {
            List<String> createJsons = new ArrayList<>();
            List<String> updateJsons = new ArrayList<>();

            if (jsonMap.get(FactGenerator.Action.CREATE) != null
                    && !jsonMap.get(FactGenerator.Action.CREATE).isEmpty()) {
                createJsons = jsonMap.get(FactGenerator.Action.CREATE);
            }

            if (jsonMap.get(FactGenerator.Action.UPDATE) != null
                    && !jsonMap.get(FactGenerator.Action.UPDATE).isEmpty()) {
                updateJsons = jsonMap.get(FactGenerator.Action.UPDATE);
            }
            return Stream.concat(createJsons.stream(), updateJsons.stream()).collect(Collectors.toList());
        }

        private Map<String, CommonConditionV1> buildConditionMap(List<String> modifiedJsons) {
            modifiedJsons.forEach(modifiedJson -> conditionMap.put(JsonObject.fromJson(modifiedJson).get()
                    .getString(JsonAttributes.ID), new CommonConditionV1()
                    .withData(new Data()
                            .withFromState(new WorkflowState())
                            .withToState(new WorkflowState())
                    )));
            return conditionMap;
        }

        /**
         * Gets modified jsons.
         *
         * @return the modified jsons
         */
        public List<String> getModifiedJsons() {
            return modifiedJsons;
        }

        /**
         * Sets modified jsons.
         *
         * @param modifiedJsons the modified jsons
         */
        public void setModifiedJsons(List<String> modifiedJsons) {
            this.modifiedJsons = modifiedJsons;
        }

        /**
         * Is bypass workflow boolean.
         *
         * @return the boolean
         */
        public boolean isBypassWorkflow() {
            return bypassWorkflow;
        }

        /**
         * Sets bypass workflow.
         *
         * @param bypassWorkflow the bypass workflow
         */
        public void setBypassWorkflow(boolean bypassWorkflow) {
            this.bypassWorkflow = bypassWorkflow;
        }

        /**
         * Gets condition map.
         *
         * @return the condition map
         */
        public Map<String, CommonConditionV1> getConditionMap() {
            return conditionMap;
        }

        /**
         * Sets condition map.
         *
         * @param conditionMap the condition map
         */
        public void setConditionMap(
                Map<String, CommonConditionV1> conditionMap) {
            this.conditionMap = conditionMap;
        }

        /**
         * Gets error list.
         *
         * @return the error list
         */
        public List<String> getErrorList() {
            return errorList;
        }

        /**
         * Sets error list.
         *
         * @param errorList the error list
         */
        public void setErrorList(List<String> errorList) {
            this.errorList = errorList;
        }

        /**
         * Gets redis client.
         *
         * @return the redis client
         */
        public RedisClient getRedisClient() {
            return redisClient;
        }

        /**
         * Sets redis client.
         *
         * @param redisClient the redis client
         */
        public void setRedisClient(RedisClient redisClient) {
            this.redisClient = redisClient;
        }

        /**
         * Gets tldb client.
         *
         * @return the tldb client
         */
        public TLDBClientRxImpl getTldbClient() {
            return tldbClient;
        }

        /**
         * Sets tldb client.
         *
         * @param tldbClient the tldb client
         */
        public void setTldbClient(TLDBClientRxImpl tldbClient) {
            this.tldbClient = tldbClient;
        }

        public BulkOperationHelper withTldbClient(TLDBClientRxImpl tldbClient) {
            this.tldbClient = tldbClient;
            return this;
        }

        /**
         * Gets the action/json map.
         *
         * @return action/json map
         */
        public Map<FactGenerator.Action, List<String>> getJsonMap() {
            return jsonMap;
        }

        /**
         * Sets the action/json map.
         *
         * @param jsonMap - action/json map
         */
        public void setJsonMap(Map<FactGenerator.Action, List<String>> jsonMap) {
            this.jsonMap = jsonMap;
        }

        /**
         * Gets error list of bad request messages.
         *
         * @return list of bad request error messages
         */
        public List<String> getBadRequestErrorList() {
            return badRequestErrorList;
        }

        /**
         * Sets error list of bad request messages.
         *
         * @param badRequestErrorList - bad request error messages
         */
        public void setBadRequestErrorList(List<String> badRequestErrorList) {
            this.badRequestErrorList = badRequestErrorList;
        }

        /**
         * Gets workflow data map.
         *
         * @return the workflow data map
         */
        public Map<String, WorkflowData> getWorkflowDataMap() {
            return workflowDataMap;
        }

        /**
         * Sets workflow data map.
         *
         * @param workflowDataMap the workflow data map
         */
        public void setWorkflowDataMap(Map<String, WorkflowData> workflowDataMap) {
            this.workflowDataMap = workflowDataMap;
        }
    }

    /**
     * Populates an updated write batch if workflow processing created one.
     *
     * @param context - dnp context
     * @param workflowProcessedJsonMap - map of jsons for write batch
     * @param batch - original batch object being updated
     * @param delegator - tldb delegator
     * @return single of write batch
     */
    public static Single<WriteBatch> populateUpdatedWriteBatchIfExists(
            DnpContextRx context, Map<FactGenerator.Action, List<String>> workflowProcessedJsonMap, WriteBatch batch,
            TLDBDelegator delegator) {

        if (workflowProcessedJsonMap.get(FactGenerator.Action.CREATE) != null
                && !workflowProcessedJsonMap.get(FactGenerator.Action.CREATE).isEmpty()) {
            context.log().debug("Updating write batch data with workflow states");
            delegator.updateCreateJsonsWithWorkflowStates(batch,
                    workflowProcessedJsonMap.get(FactGenerator.Action.CREATE));
        }

        if (workflowProcessedJsonMap.get(FactGenerator.Action.UPDATE) != null
                && !workflowProcessedJsonMap.get(FactGenerator.Action.UPDATE).isEmpty()) {
            context.log().debug("Updating write batch update data with workflow states");
            delegator.updateUpdateJsonsWithWorkflowStates(batch,
                    workflowProcessedJsonMap.get(FactGenerator.Action.UPDATE));
        }
        return Single.just(batch);
    }

    /**
     * Disables workflow is running locally,
     * unless workflow is enabled in the run configurations.
     * @param dnpContextRx DNP context
     * @return false if not bypassing workflow
     */
    public static boolean bypassWorkflow(DnpContextRx dnpContextRx) {
        return dnpContextRx == null || (PropertiesUtils.isLocal() ? !PropertiesUtils.workflowEnabledLocal() :
                !isWorkflowEnabledRemote(dnpContextRx));
    }

    /**
     * Check the config to see if workflowEnabled parameter is set.
     * Defaults to true.
     * @return boolean workflowEnabled
     */
    private static boolean isWorkflowEnabledRemote(DnpContextRx dnpContextRx) {
        return dnpContextRx.configuration().getValue("workflowEnabled", true, Boolean.class);
    }

    /**
     * Check the json object to see if it is a sub or base object type.
     *
     * @param context       context
     * @param jsonObject    jsonObject being processed
     * @return Object type string as it appears on the request. Base object type will be an FQN.
     */
    public static String getObjectTypeFromJson(DnpContextRx context, JsonObject jsonObject) {
        String objectType = jsonObject.getString(JsonAttributes.OBJECT_TYPE);
        if (!StringUtils.isEmpty(jsonObject.getString(JsonAttributes.SUB_TYPE))) {
            String owningApp = objectType.split(":")[0];
            objectType = owningApp + ":" + jsonObject.getString(JsonAttributes.SUB_TYPE);
        }
        context.log().debug("Processing object type: " + objectType);
        return objectType;
    }

    /**
     * Validation of a transaction workflow.
     *
     * @param transactionWorkflowJson - transaction workflow json to be added to the db
     * @param jsonFromStore           - transaction workflow json from the db
     * @param operation               - type of s3 operation
     * @param keyRelative             - s3 key relative
     * @param contextLogger           - logger
     * @return something
     */
    public static Single<JsonObject> validateTransactionWorkflow(JsonObject transactionWorkflowJson,
                                                                 JsonObject jsonFromStore,
                                                                 S3WriteOperation operation,
                                                                 String keyRelative, ContextLogger contextLogger) {
        if (operation == S3WriteOperation.UPDATE) {
            return validateTransactionWorkflowUpdate(transactionWorkflowJson, jsonFromStore, contextLogger);
        } else if (operation == S3WriteOperation.CREATE) {
            return validateNewTransactionWorkflow(transactionWorkflowJson);
        } else {
            return Single.error(new AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + keyRelative));
        }
    }

    /**
     * Validation of a new transaction workflow.
     *
     * @param transactionWorkflowJson - transaction workflow json
     * @return validated json
     */
    private static Single<JsonObject> validateNewTransactionWorkflow(JsonObject transactionWorkflowJson) {
        TransactionProcessStatus processStatus = TransactionProcessStatus
                .fromValue(transactionWorkflowJson.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getString(JsonAttributes.PROCESS_STATUS));

        if (processStatus != TransactionProcessStatus.PENDING_START
                && processStatus != TransactionProcessStatus.SUBMITTED) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_CREATE_FAILED));
        } else {
            return Single.just(transactionWorkflowJson);
        }
    }

    /**
     * Validation of a transaction workflow update.
     *
     * @param transactionWorkflowJson - transaction workflow json
     * @param jsonFromStore           - transaction workflow json from db
     * @param contextLogger           - logger
     * @return validated json
     */
    private static Single<JsonObject> validateTransactionWorkflowUpdate(JsonObject transactionWorkflowJson,
                                                                        JsonObject jsonFromStore,
                                                                        ContextLogger contextLogger) {
        contextLogger.debug("Validate transaction, json from store: " + jsonFromStore);
        contextLogger.debug("Validate transaction, new json: " + transactionWorkflowJson);

        TransactionProcessStatus processStatusFromStore = TransactionProcessStatus
                .fromValue(jsonFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getString(JsonAttributes.PROCESS_STATUS));
        TransactionProcessStatus newProcessStatus = TransactionProcessStatus
                .fromValue(transactionWorkflowJson.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .getString(JsonAttributes.PROCESS_STATUS));

        if (processStatusFromStore == TransactionProcessStatus.PENDING_START
                && (newProcessStatus != TransactionProcessStatus.PENDING_START
                && newProcessStatus != TransactionProcessStatus.SUBMITTED)) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_PENDING_START_STATE_FAILED));
        } else if ((isStatusPaused(processStatusFromStore) && isStatusCompleted(newProcessStatus))
                && isWorkflowStateChanged(transactionWorkflowJson, jsonFromStore)) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_WORKFLOW_STATE_FAILED));
        } else if (processStatusFromStore == TransactionProcessStatus.ACTIVE) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_ACTIVE_FAIL));
        } else if (processStatusFromStore == TransactionProcessStatus.SUBMITTED
                && ((newProcessStatus != TransactionProcessStatus.PENDING_START
                && newProcessStatus != TransactionProcessStatus.ERROR)
                || isTransactionWorkflowHeaderChangeInvalid(transactionWorkflowJson, jsonFromStore, null))) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_SUBMITTED_FAIL));
        } else if (processStatusFromStore == TransactionProcessStatus.RETRYING) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_ERROR_RETRYABLE_FAIL));
        } else if (processStatusFromStore == TransactionProcessStatus.DONE
                && isTransactionWorkflowHeaderChangeInvalid(transactionWorkflowJson, jsonFromStore, null)) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_SUCCESS_FAIL));
        } else if (processStatusFromStore == TransactionProcessStatus.ERROR
                && isTransactionWorkflowHeaderChangeInvalid(transactionWorkflowJson, jsonFromStore, null)) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_ERROR_FATAL_FAIL));
        } else if (checkPausedStatusChangeInvalid(processStatusFromStore, newProcessStatus)) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_PAUSED_STATE_FAILED));
        } else if (isStatusPaused(processStatusFromStore)
                && isTransactionWorkflowHeaderChangeInvalid(transactionWorkflowJson, jsonFromStore, null)) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_PAUSED_FAIL));
        } else if (StringUtils.isNotBlank(jsonFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION))
                && StringUtils.isBlank(transactionWorkflowJson.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.BASE_TRANSITION_POST_ACTION))
                && (newProcessStatus != TransactionProcessStatus.PAUSED
                || processStatusFromStore != TransactionProcessStatus.PAUSED)) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_BTPA_FAILED));
        } else if (StringUtils.isNotBlank(jsonFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION))
                && StringUtils.isBlank(transactionWorkflowJson.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION))
                && (newProcessStatus != TransactionProcessStatus.PAUSED
                || processStatusFromStore != TransactionProcessStatus.PAUSED)) {
            return Single.error(new BadRequestException(TRANSACTION_WORKFLOW_UPDATE_CTPA_FAILED));
        } else {
            return Single.just(transactionWorkflowJson);
        }
    }

    /**
     * Makes sure a paused transaction has a valid status change if applicable.
     *
     * @param processStatusFromStore Original process status
     * @param processStatus change to process status
     * @return true if invalid; false if valid
     */
    private static boolean checkPausedStatusChangeInvalid(
            TransactionProcessStatus processStatusFromStore, TransactionProcessStatus processStatus) {
        return (processStatusFromStore == TransactionProcessStatus.PAUSED
                && (processStatus != TransactionProcessStatus.DONE
                && processStatus != TransactionProcessStatus.SUBMITTED
                && processStatus != TransactionProcessStatus.PAUSED))
                || (processStatusFromStore == TransactionProcessStatus.PAUSED_WTH_ERROR
                && (processStatus != TransactionProcessStatus.DONE
                && processStatus != TransactionProcessStatus.SUBMITTED
                && processStatus != TransactionProcessStatus.PAUSED_WTH_ERROR));
    }

    /**
     * Checks if the headers from the json are different from the json in the database.
     *
     * @param transactionWorkflowJson - workflow json object
     * @param jsonFromStore - workflow json object from the database
     * @param s3Owner - Caller for update. TWR follows different rules if it's the owner.
     * @return isTransactionWorkflowHeaderChanged boolean
     */
    public static boolean isTransactionWorkflowHeaderChangeInvalid(
            JsonObject transactionWorkflowJson, JsonObject jsonFromStore, S3ClientOwner s3Owner) {
        JsonObject newDetails = transactionWorkflowJson.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        JsonObject detailsFromStore = jsonFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
        if (StringUtils.equals(detailsFromStore.getString(JsonAttributes.PROCESS_STATUS),
                TransactionProcessStatus.DONE.value())
                && !(StringUtils.equals(newDetails.getString(JsonAttributes.PROCESS_STATUS),
                TransactionProcessStatus.DONE.value())
                || StringUtils.equals(newDetails.getString(JsonAttributes.PROCESS_STATUS),
                        TransactionProcessStatus.SUBMITTED.value()))) {
            return true;
        } else if (StringUtils.equals(detailsFromStore.getString(JsonAttributes.PROCESS_STATUS),
                TransactionProcessStatus.ERROR.value())
                && !(StringUtils.equals(newDetails.getString(JsonAttributes.PROCESS_STATUS),
                TransactionProcessStatus.ERROR.value())
                || StringUtils.equals(newDetails.getString(JsonAttributes.PROCESS_STATUS),
                TransactionProcessStatus.SUBMITTED.value()))) {
            return true;
        } else if (hasInvalidCurrentProcessStatus(detailsFromStore, newDetails, s3Owner)) {
            return true;
        } else if (!StringUtils.equals(detailsFromStore.getString(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID),
                newDetails.getString(JsonAttributes.PAUSED_MESSAGE_PROCESSING_ID))) {
            return true;
        } else if (!StringUtils.equals(detailsFromStore.getString(JsonAttributes.BASE_TRANSITION_POST_ACTION),
                newDetails.getString(JsonAttributes.BASE_TRANSITION_POST_ACTION))) {
            return true;
        } else if (!StringUtils.equals(detailsFromStore.getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION),
                newDetails.getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION))) {
            return true;
        } else if (!Objects.equals(detailsFromStore.getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 0L),
                newDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 0L))) {
            return true;
        } else if (!Objects.equals(detailsFromStore.getLong(JsonAttributes.TRANSACTION_PAUSED_START_TIME, 0L),
                newDetails.getLong(JsonAttributes.TRANSACTION_PAUSED_START_TIME, 0L))) {
            return true;
        } else if (!Objects.equals(detailsFromStore.getLong(JsonAttributes.TRANSACTION_PAUSED_DURATION, 0L),
                newDetails.getLong(JsonAttributes.TRANSACTION_PAUSED_DURATION, 0L))) {
            return true;
        } else if (!Objects.equals(detailsFromStore.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 0L),
                newDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 0L))) {
            return true;
        } else if (!StringUtils.equals(detailsFromStore.getString(JsonAttributes.MESSAGE_SERVICE),
                newDetails.getString(JsonAttributes.MESSAGE_SERVICE))) {
            return true;
        } else if (StringUtils.equals(detailsFromStore.getString(JsonAttributes.PROCESS_STATUS),
                TransactionProcessStatus.SUBMITTED.value())) {
            if (!StringUtils.equals(jsonFromStore.getString(JsonAttributes.WORKFLOW_BASE_STATE),
                    transactionWorkflowJson.getString(JsonAttributes.WORKFLOW_BASE_STATE))) {
                return true;
            } else if (!StringUtils.equals(jsonFromStore.getString(JsonAttributes.WORKFLOW_SUB_STATE),
                    transactionWorkflowJson.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
                return true;
            } else {
                return false;
            }
        } else {
            return false;
        }
    }

    private static boolean hasInvalidCurrentProcessStatus(JsonObject detailsFromStore,
                                                          JsonObject newDetails, S3ClientOwner s3Owner) {
        String newStatus = newDetails.getString(JsonAttributes.PROCESS_STATUS);
        TransactionProcessStatus statusFromStore = TransactionProcessStatus.fromValue(
                detailsFromStore.getString(JsonAttributes.PROCESS_STATUS));
        if (S3ClientOwner.TRACELINK_TWF.equals(s3Owner)) {
            return !(newStatus.equals(TransactionProcessStatus.ACTIVE.value())
                    || newStatus.equals(TransactionProcessStatus.DONE.value())
                    || newStatus.equals(TransactionProcessStatus.PAUSED.value())
                    || newStatus.equals(TransactionProcessStatus.PAUSED_WTH_ERROR.value())
                    || (TransactionProcessStatus.SUBMITTED.equals(statusFromStore)
                    && StringUtils.equals(TransactionProcessStatus.SUBMITTED.value(), newStatus)));
        } else {
            if (isStatusPaused(statusFromStore)) {
                return !(isStatusPaused(TransactionProcessStatus.fromValue(newStatus))
                        || newStatus.equals(TransactionProcessStatus.SUBMITTED.value())
                        || newStatus.equals(TransactionProcessStatus.DONE.value()));
            } else {
                return !(newStatus.equals(TransactionProcessStatus.SUBMITTED.value())
                        || newStatus.equals(TransactionProcessStatus.DONE.value())
                        || newStatus.equals(TransactionProcessStatus.PENDING_START.value())
                        || newStatus.equals(TransactionProcessStatus.ERROR.value()));
            }
        }
    }

    /**
     * Checks if the json object is a transaction workflow.
     *
     * @param jsonObject - json object
     * @return flag if json object is a transaction workflow
     */
    public static boolean isTransactionWorkflow(JsonObject jsonObject) {
        return jsonObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS) != null;
    }

    /**
     * Checks if transaction status is unsubmitted.
     *
     * @param transactionDetails - from transaction object
     * @return flag if unsubmitted transaction
     */
    public static boolean isUnsubmittedTransactionWorkflow(JsonObject transactionDetails) {
        return Objects.isNull(transactionDetails)
                || StringUtils.isEmpty(transactionDetails.getString(JsonAttributes.PROCESS_STATUS))
                || StringUtils.equals(TransactionProcessStatus.PENDING_START.value(),
                transactionDetails.getString(JsonAttributes.PROCESS_STATUS));
    }

    /**
     * Builds an S3 keyRelative for a transaction object based on its guid and object type.
     *
     * @param guid       ID on header
     * @param objectType schemaId on header
     * @return keyRelative for transaction object in S3
     */
    public static String buildTransactionObjectKeyRelative(String guid, String objectType) {
        return String.join("/", S3ClientOwner.TRACELINK_TWF.toString(),
                StringUtils.substring(guid, 0, 2), "objectType=" + objectType, "id=" + guid);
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
    public static JsonObject getElasticSearchJson(DnpContextRx context, TLJsonObject transaction) {
        JsonObject elasticSearchJson = transaction.copy();
        JsonObject data = transaction.getJsonObject(JsonAttributes.DATA);
        elasticSearchJson.remove(JsonAttributes.DATA);
        elasticSearchJson.put(transaction.getString(JsonAttributes.SCHEMA_ID), data);
        context.log().debug("Upserting transaction workflow index to ES: " + elasticSearchJson);
        return elasticSearchJson;
    }
    
    /**
     * Checks if a transaction process status is paused.
     *
     * @param status status for transaction
     * @return true if one of the paused statuses
     */
    public static boolean isStatusPaused(TransactionProcessStatus status) {
        return TransactionProcessStatus.PAUSED.equals(status)
                || TransactionProcessStatus.PAUSED_WTH_ERROR.equals(status);
    }

    /**
     * Checks if a transaction process status is for a completed transaction.
     *
     * @param status status for transaction
     * @return true if one of the completed statuses
     */
    public static boolean isStatusCompleted(TransactionProcessStatus status) {
        return TransactionProcessStatus.DONE.equals(status) || TransactionProcessStatus.ERROR.equals(status);
    }

    /**
     * Checks if a TPA Status should enable BTPA operations.
     *
     * @param status TPA Status of transaction
     * @return True for PENDING, PERSISTS_AND_REPEAT, PERSIST_AND_REPEAT_BREAK
     */
    public static boolean isBtpaOperationStatus(TransitionPostActionStatus status) {
        return TransitionPostActionStatus.PENDING.equals(status)
                || TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT.equals(status)
                || TransitionPostActionStatus.BTPA_PERSIST_AND_REPEAT_BREAK.equals(status);
    }

    /**
     * Formats an invalid transition error.
     *
     * @param fromBase from base state
     * @param fromSub from sub state (can be null)
     * @param toBase to base state
     * @param toSub to Sub state (can be null)
     * @param objectType object undergoing transition
     * @return String for an error regarding an invalid transition
     */
    public static String getInvalidTransitionError(
            String fromBase, String fromSub, String toBase, String toSub, String objectType) {
        if (StringUtils.isNotEmpty(fromSub)) {
            fromBase += "," + fromSub;
        }
        if (StringUtils.isNotEmpty(toSub)) {
            toBase += "," + toSub;
        }
        return INVALID_TRANSITION + "from [" + fromBase + "] to [" + toBase + "] for object: " + objectType;
    }

    /**
     * Generates a guid and creates the identifier for the transaction.
     *
     * @param objectType - object type
     * @return transaction identifier for s3
     */
    public static String generateTransactionS3Id(String objectType) {
        String guid = DnpUtils.uuid();
        String keyRelative = WorldviewWorkflowHelper.buildTransactionObjectKeyRelative(guid, objectType);
        return S3TypeEnum.STATIC + SCHEMA_CONNECTOR + keyRelative;
    }

    /**
     * Gets the key relative from the transaction identifier.
     *
     * @param transactionId - transaction identifier
     * @return key relative
     */
    public static String getKeyRelativeFromTransaction(String transactionId) {
        String[] array = StringUtils.split(transactionId, SCHEMA_CONNECTOR);
        return array[1];
    }

    /**
     * Reads the existing object from S3 (if applicable) and updates it with the given transaction data.
     *
     * @param context   The DnpContextRx providing logging and worldview access.
     * @param transaction The transaction object containing new or updated fields to be persisted.
     * @param keyRelative  The unique identifier of the object in S3.
     * @return A Single emitting the {@link WriteResult} after the update completes.
     */
    public static Single<WriteResult> updateTransactionInS3WithUpdatedDataVersion(
            DnpContextRx context, TLJsonObject transaction, String keyRelative) {
        return context.worldview().s3().getModeledObject(
                        S3TypeEnum.STATIC, keyRelative,
                        S3Options.builder().withEnableOptimisticLocking(true).build())
                .toSingle(new JsonObject())
                .map(existingObject -> transaction.put(
                        JsonAttributes.DATA_VERSION, existingObject.getValue(JsonAttributes.DATA_VERSION)))
                .flatMap(transactionObject ->
                        context.worldview().tls3().upsert(S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, keyRelative,
                                transactionObject, S3Options.builder().withEnableOptimisticLocking(true).build()));

    }

    /**
     * Removes transaction processing–related fields (such as
     * {@code transactionProcessingStartTime}, {@code transactionProcessingDuration},
     * {@code transactionPausedStartTime}, etc.) from the given transaction JSON object
     * and updates the modified transaction object into S3 storage.
     *
     * <p>This method is typically used when certain workflow or schema validations
     * fail because these processing fields are not part of the object schema.
     * It ensures that only schema-compliant data is persisted to S3.</p>
     *
     * @param context   the {@link DnpContextRx} execution context containing logging and configuration information
     * @param transaction the {@link TLJsonObject} representing the transaction whose
     *                    processing fields need to be removed
     * @param keyRelative  the unique identifier of the object to be updated in S3
     * @param errMessage  the error message got when exception is raised
     * @param isBeginTransition  It is boolean flag to check is transaction started new or existing
     * @return a {@link Single} emitting the {@link WriteResult} once the S3 update operation completes
     */
    public static Single<WriteResult> removeTransactionProcessingFieldsUpdateIntoS3(
            DnpContextRx context, TLJsonObject transaction, String keyRelative, String errMessage,
            Boolean isBeginTransition) {
        if (errMessage.contains(IS_RESPONSE_SENT_VALIDATION)) {
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).remove(
                    JsonAttributes.IS_RESPONSE_SENT);
        }
        if (errMessage.contains(TRANSACTION_START_TIME_VALIDATION)
                || errMessage.contains(TRANSACTION_DURATION_VALIDATION)
                || errMessage.contains(TRANSACTION_PAUSED_TIME_VALIDATION)
                || errMessage.contains(TRANSACTION_PAUSED_DURATION_VALIDATION)) {
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).remove(
                    JsonAttributes.TRANSACTION_PROCESSING_START_TIME);
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).remove(
                    JsonAttributes.TRANSACTION_PROCESSING_DURATION);
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).remove(
                    JsonAttributes.TRANSACTION_PAUSED_START_TIME);
            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).remove(
                    JsonAttributes.TRANSACTION_PAUSED_DURATION);
        }

        context.log().debug("Writing fields removed transaction workflow to " + keyRelative
                + " isBegin: " + isBeginTransition + " with transaction: " + transaction);
        return context.worldview().tls3().upsert(
                S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE, keyRelative, transaction,
                S3Options.builder().withEnableOptimisticLocking(true).build());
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
    public static Single<Pair<WorkflowData.Transition, JsonObject>> findPerformedTransition(
            DnpContextRx context, CommonConditionV1 condition, WorkflowData workflow, JsonObject transaction) {
        return findBaseStateTransition(context, condition, workflow, transaction)
                .flatMap(transition -> findSubStateTransition(context, condition, workflow, transaction, transition));
    }

    /**
     * Take the transition that was made for the object and try to find the whole substate transition
     * object in the sub workflow if it exists.
     * If a Base transition post action (BTPA) exists, populate it on the Transaction so
     * the main handler can send that request after this handler returns a response to it.
     *
     * @param context             DNP Context
     * @param condition           From and To state
     * @param workflow            Whole workflow
     * @param transaction         current state information
     * @param baseStateTransition base state transition
     * @return Substate transition object if it exists. If not, returns the base transition that was passed in.
     */
    private static Single<Pair<WorkflowData.Transition, JsonObject>> findSubStateTransition(
            DnpContextRx context, CommonConditionV1 condition, WorkflowData workflow, JsonObject transaction,
            WorkflowData.Transition baseStateTransition) {
        transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .remove(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION);
        if ((Objects.nonNull(workflow.getSubWorkflow())
                && Objects.nonNull(workflow.getSubWorkflow().getCustomTransitions()))
                || Objects.isNull(baseStateTransition)) {
            context.log().debug(" We're attempting to find the sub state transition. logging "
                    + "condition again: {}", condition);
            return Single.fromCallable(() -> workflow.getSubWorkflow().getCustomTransitions().stream()
                            .filter(subStateTransition -> {
                                boolean found = StringUtils.equals(condition.getData().getFromState().getBaseState(),
                                        subStateTransition.fromBaseState)
                                        && StringUtils.equals(
                                        condition.getData().getToState().getBaseState(),
                                        subStateTransition.toBaseState)
                                        && StringUtils.equals(
                                        condition.getData().getFromState().getSubState(),
                                        subStateTransition.fromSubState)
                                        && StringUtils.equals(
                                        condition.getData().getToState().getSubState(),
                                        subStateTransition.toSubState);
                                context.log().debug(" did we find something in [{}]: {}",
                                        subStateTransition, found);
                                return found;
                            })
                            .findAny())
                    .flatMap(optionalCustomTransition -> {
                        transaction.getJsonObject(JsonAttributes.DATA)
                                .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                        TransitionPostActionStatus.PENDING.value());
                        String btpa = getMessageSentForBstpaString(
                                baseStateTransition.messageService, baseStateTransition.messageTypeFqn);
                        if (StringUtils.isNotEmpty(btpa)) {
                            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                    .put(JsonAttributes.BASE_TRANSITION_POST_ACTION, btpa);
                            transaction.getJsonObject(JsonAttributes.DATA)
                                    .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                            TransitionPostActionStatus.PENDING.value());
                        } else if (!StringUtils.equals(condition.getData().getFromState().getBaseState(),
                                condition.getData().getToState().getBaseState())) {
                            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                    .remove(JsonAttributes.BASE_TRANSITION_POST_ACTION);
                            transaction.getJsonObject(JsonAttributes.DATA)
                                    .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                            TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value());
                        }
                        if (optionalCustomTransition.isPresent()) {
                            context.log().debug(" Found, setting CTPA if snippets exist");
                            if (!optionalCustomTransition.get().customTransitionActions.isEmpty()) {
                                String ctpa = optionalCustomTransition.get().fromBaseState + ","
                                        + optionalCustomTransition.get().fromSubState + ":"
                                        + optionalCustomTransition.get().toBaseState + ","
                                        + optionalCustomTransition.get().toSubState;
                                transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                        .put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION, ctpa);
                                if (StringUtils.isEmpty(btpa)) {
                                    transaction.getJsonObject(JsonAttributes.DATA)
                                            .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                                    TransitionPostActionStatus.BTPA_COMPLETED.value());
                                }
                            } else if (StringUtils.isEmpty(btpa)) {
                                transaction.getJsonObject(JsonAttributes.DATA)
                                        .put(JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                                TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value());
                            }
                            context.log().debug(" Going to return custom transition: {}",
                                    optionalCustomTransition.get());
                            return Single.just(Pair.of(
                                    optionalCustomTransition.get()
                                            .withMessageTypeFqn(baseStateTransition.messageTypeFqn)
                                            .withMessageService(baseStateTransition.messageService), transaction));
                        } else {
                            context.log().debug(" Nope not found, just BTPA");
                            return Single.just(Pair.of(baseStateTransition, transaction));
                        }
                    });
        } else {
            context.log().debug(" No custom transition attempted whatsoever");
            String btpa = getMessageSentForBstpaString(
                    baseStateTransition.messageService, baseStateTransition.messageTypeFqn);
            if (StringUtils.isEmpty(btpa)) {
                transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .remove(JsonAttributes.BASE_TRANSITION_POST_ACTION);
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
            context.log().debug(" Going to return base transition: {}", baseStateTransition);
            return Single.just(Pair.of(baseStateTransition, transaction));
        }
    }


    /**
     * Take the transition that was made for the object and find the whole transition object in the base workflow.
     *
     * @param context     context
     * @param condition   From and To state
     * @param workflow    Whole workflow
     * @param transaction OBject to update if a base state transition occurs while paused
     * @return Single transition object. Returns a new object if a matching one was not found.
     */
    private static Single<WorkflowData.Transition> findBaseStateTransition(
            DnpContextRx context, CommonConditionV1 condition, WorkflowData workflow, JsonObject transaction) {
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
                        context.log().debug("Found a base state transition: {}", transition.get());
                        if (isStatusPaused(TransactionProcessStatus.fromValue(
                                transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                        .getString(JsonAttributes.PROCESS_STATUS)))) {
                            transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(
                                    JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
                            transaction.getJsonObject(JsonAttributes.DATA).put(
                                    JsonAttributes.TRANSITION_POST_ACTION_STATUS,
                                    TransitionPostActionStatus.PENDING.value());
                        }
                        return transition.get();
                    }
                });
    }

    /**
     * Standardizes the construction of the string populated for messageSentForBstpa.
     *
     * @param messageService MessageService to send to
     * @param messageType MessageType to send to
     * @return messageService|messageType, can be null
     */
    private static String getMessageSentForBstpaString(String messageService, String messageType) {
        return (StringUtils.isNotEmpty(messageService) && StringUtils.isNotEmpty(messageType)
                && !StringUtils.equals(MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, messageType))
                ? String.join("|", messageService, messageType)
                : null;
    }

    /**
     * Converts the guid into a s3 identifier.
     *
     * @param id - guid
     * @param objectType - object type
     * @return s3 identifier
     */
    public static String convertGuidToS3Identifier(String id, String objectType) {
        if (!StringUtils.contains(id, SCHEMA_CONNECTOR)) {
            String keyRelative = WorldviewWorkflowHelper.buildTransactionObjectKeyRelative(id, objectType);
            id = S3TypeEnum.STATIC + SCHEMA_CONNECTOR + keyRelative;
        }
        return id;
    }

    /**
     * Calculates and updates the transaction processing time and pause duration.
     *
     * - If TRANSACTION_PROCESSING_START_TIME is greater than 0, increments
     *   TRANSACTION_PROCESSING_DURATION and resets the start time to 0.
     * - If TRANSACTION_PAUSED_START_TIME is greater than 0, increments
     *   TRANSACTION_PAUSED_DURATION and resets the pause start time to 0.
     *
     * @param transactionDetails JSON object containing transaction attributes
     * @param lastUpdatedTime last updated transaction time in S3
     * @return the same {@code transactionDetails} object, updated with recalculated
     *         processing and pause durations
     */
    public static JsonObject calculateTransactionProcessingTime(JsonObject transactionDetails, Long lastUpdatedTime) {
        long transactionDuration = transactionDetails.getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 0L);
        long newDuration = (Instant.now().toEpochMilli() - lastUpdatedTime) + transactionDuration;
        transactionDetails.put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, newDuration);
        return transactionDetails;
    }


    /**
     * Calculates and updates the transaction pause duration.
     *
     * - If {@code TRANSACTION_PAUSED_START_TIME} is greater than 0, calculates
     *   the new pause duration as the difference between the current system time
     *   and the recorded pause start time, adjusted for any existing
     *   {@code TRANSACTION_PAUSED_DURATION}.
     * - Updates the {@code TRANSACTION_PAUSED_DURATION} field with the new value.
     *
     * @param transactionDetails JSON object containing transaction attributes such as
     *                           {@code TRANSACTION_PAUSED_START_TIME} and
     *                           {@code TRANSACTION_PAUSED_DURATION}
     * @param lastUpdatedDateTime last updated transaction time in S3
     * @return the same {@code transactionDetails} object, updated with the recalculated
     *         pause duration
     */
    public static JsonObject calculateTransactionPauseTime(JsonObject transactionDetails, Long lastUpdatedDateTime) {

        long currentPauseDuration = transactionDetails.getLong(JsonAttributes.TRANSACTION_PAUSED_DURATION, 0L);
        long newPauseDuration = (Instant.now().toEpochMilli() - lastUpdatedDateTime) + currentPauseDuration;
        transactionDetails.put(JsonAttributes.TRANSACTION_PAUSED_DURATION, newPauseDuration);
        return transactionDetails;
    }
}