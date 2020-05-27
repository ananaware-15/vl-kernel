package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.authorizationmanager.policyv1.AuthorizationManagerPolicyV1;
import com.tracelink.dnp.pojos.authorizationmanager.policyv1.Data;
import com.tracelink.dnp.pojos.authorizationmanager.queryapplicationownspolicyresponsev1.AuthorizationManagerQueryApplicationOwnsPolicyResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.queryapplicationownspolicyv1.AuthorizationManagerQueryApplicationOwnsPolicyV1;
import com.tracelink.dnp.pojos.authorizationmanager.readpolicyresponsev1.AuthorizationManagerReadPolicyResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.readpolicyv1.AuthorizationManagerReadPolicyV1;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.utils.AuthQueryUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.jsonwebtoken.lang.Assert;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

public class TLPolicyLoader {

    private static TLPolicyLoader tlPolicyLoader = null;
    private static TLOpaClient opaClient = null;
    private static Vertx vertx = null;
    private static Context context;
    private static final String QUERY_APPLICATION_POLICY = "authorization-manager:query-applicationOwnsPolicy:v1";
    private static final String READ_POLICY_ADDR = "authorization-manager:read-policy:v1";
    private static String applicationId;
    private static Map<String,AuthorizationManagerPolicyV1> currentlyLoadedPolicies = new HashMap<>();
    private static Map<String, String> currentPolicies = new HashMap<>();
    private static Map<String, Pair<Integer, OpaOperation>> opaPolicyOperationMap;
    private static Map<String, Integer> policyDataVersionMap = new HashMap<>();
    private static Long loadingInterval;
    private static ContextLogger defaultLogger;
    private static final String QUERY_SCHEMA_ID = "authorization-manager:applicationOwnsPolicy:v1.json";
    private static final String AUTHORIZATION_MANAGER_APP_NAME = "authorization-manager";


    private enum OpaOperation {
        CREATE,
        UPDATE,
        DELETE,
        IGNORE
    }

    enum Status {
        ACTIVE,
        INACTIVE
    }

    private TLPolicyLoader(Context con, Vertx ver, Integer opaClientPort,String appId, Long interval,
                           ContextLogger logger) {
        defaultLogger = logger;
        vertx = ver;
        opaClient = new TLOpaClient(opaClientPort, vertx);
        context = con;
        applicationId = appId;
        loadingInterval = interval;
    }

    public static Map<String, String> getCurrentPolicies() {
        return currentPolicies;
    }

    public static void setCurrentPolicies(Map<String, String> currentPolicies) {
        TLPolicyLoader.currentPolicies = currentPolicies;
    }

    /**
     * init policyLoader by setting context
     * @param context - The context for init
     * @param vertx - The vertx
     * @param opaClientPort - The port number of opa web client
     * @param appId - current application id for which policies to be loaded from auth-manager
     * @param delay time interval between polling calls to authorization-manager for policy updates
     * @param defaultLogger default logger
     * @return policyLoader instance
     */
    public static TLPolicyLoader init(Context context, Vertx vertx, Integer opaClientPort, String appId, Long delay,
                                      ContextLogger defaultLogger) {
        tlPolicyLoader = new TLPolicyLoader(context, vertx, opaClientPort, appId, delay, defaultLogger);
        return tlPolicyLoader;
    }

    /**
     * Get list of policy that end with specific name
     * @param policyName specific policy name
     * @return list of policy that end with specific name
     */
    static List<String> searchPolicyEndWith(String policyName) {
        //TODO: this mapping might change during the future impl of policyLoader
        // but there should be a function that supports "searchPolicyEndWith" feature
//        defaultLogger.debug("search in map " + policyName);
//        return currentlyLoadedPolicies
//                .values()
//                .stream()
//                .filter(policyV1 -> {
//                    String fullName = policyV1.getData().getPolicyType() + "." + policyV1.getData().getName();
//                    return fullName.endsWith(policyName);
//                })
//                .map(policyV1 -> policyV1.getData().getPolicyType() + "." + policyV1.getData().getName())
//                .collect(Collectors.toList());

        return currentPolicies
                .values()
                .stream()
                .filter(pName -> pName.endsWith(policyName))
                .collect(Collectors.toList());
    }

    /**
     * invokes the periodic polling and loading of policies for application.
     * @return completable
     */
    public Completable startPolicyLoading() {
        vertx.setPeriodic(loadingInterval, ar -> periodicPolling().subscribe());
        return Completable.complete();
    }

    /**
     * performs querying authorization for application policies, parsing result , fetching policies and building
     * operations based on the status of the policy
     * @return completable
     */
    private Completable periodicPolling() {
        opaPolicyOperationMap = new HashMap<>();
        String applicationOwnsPolicyQuery = AuthQueryUtils.getQuery(QUERY_SCHEMA_ID,applicationId).toString();
        return Json.decodeValue(applicationOwnsPolicyQuery, AuthorizationManagerQueryApplicationOwnsPolicyV1.class)
                .map(Single::just)
                .getOrElseGet(Single::error)
                .flatMap(TLPolicyLoader::queryApplicationOwnsPolicies)
                .flatMap(s -> Single.fromCallable(() -> handleResponse(s)))
                .flatMap(TLPolicyLoader::readPolicies)
                .flatMapCompletable(TLPolicyLoader::buildResult);
    }

    /**
     *
     * @param queryRequest input query request for the relationship appOwnsPolicy in authorization-manager.
     * @return response consisting of the query results, containing all linked policy ids to this application.
     */
    private static Single<AuthorizationManagerQueryApplicationOwnsPolicyResponseV1> queryApplicationOwnsPolicies(
            AuthorizationManagerQueryApplicationOwnsPolicyV1 queryRequest) {
        defaultLogger.debug("queryApplicationOwnsPolicies(): Start .. ");
        return Try.of(() ->
                context.client().events().sendRx(QUERY_APPLICATION_POLICY, AUTHORIZATION_MANAGER_APP_NAME, context,
                        queryRequest, AuthorizationManagerQueryApplicationOwnsPolicyResponseV1.class)
                        .doOnSuccess(res -> {
                            if (res.getDocuments() != null) {
                                defaultLogger.debug("Fetched " + res.getDocuments().size() + " policies");
                            }
                        })
                        .doOnError(err ->
                                defaultLogger.error("Error querying policies from authorization-manager." + err))
                        .onErrorResumeNext(err -> Single.error(new InternalServerErrorException(err.getMessage())
                        ))).getOrElseGet(Single::error);
    }

    /**
     *
     * @param queryResult handle the result of appOwnsPolicy query and return the list of policy ids.
     * @return List of all the policies that belongs to the queried application.
     */
    private static List<String> handleResponse(AuthorizationManagerQueryApplicationOwnsPolicyResponseV1 queryResult) {
        defaultLogger.debug("handleResponse,total documents fetched ..." + queryResult.getDocuments().size());
        return queryResult.getDocuments().stream()
                .map(doc -> doc.getPayload().getData().getToId())
                .collect(Collectors.toList());
    }

    /**
     * Read the authorization manager for the policies and build the policy object for each policy to be stored in OPA
     * @param policyIds list of policy ids
     * @return Single of all policies response
     */
    private static Single<List<AuthorizationManagerReadPolicyResponseV1>> readPolicies(List<String> policyIds) {
        defaultLogger.debug("read policies: " + policyIds.size());
        if (policyIds.size() > 0) {
            return Observable.fromIterable(policyIds)
                    .map(policyId -> new AuthorizationManagerReadPolicyV1().withId(policyId))
                    .flatMapSingle(readRequest -> context.client().events()
                            .sendRx(READ_POLICY_ADDR, AUTHORIZATION_MANAGER_APP_NAME, context, readRequest,
                                    AuthorizationManagerReadPolicyResponseV1.class))
                    .doOnError(err -> defaultLogger.error("failed to read policy from authz: " , err))
                    .toList();
        }
        return Single.just(new ArrayList<>());
    }

    /**
     * Build a list of currently loaded polices and operationMap for OPA operation to be performed on policy
     * @param policies list of policies
     * @return Completable
     */
    private static Completable buildResult(List<AuthorizationManagerReadPolicyResponseV1> policies) {
        if (!policies.isEmpty()) {
            ;        return Observable.fromIterable(policies)
                    .map(TLPolicyLoader::createPolicyOperationPair)
                    .flatMapSingle(pair -> updateOpa(pair.getLeft(), pair.getRight()))
                    .toList().ignoreElement();
        } else {
            defaultLogger.debug("No policies to process");
        }
        return Completable.complete();
    }

    /**
     * Based on policy status and version, map an operation to be performed in OPA
     * @param policy policy
     */
//    private static void buildPolicyOperationMap(AuthorizationManagerReadPolicyResponseV1 policy) {
//        Assert.notNull(policy);
//        int policyVersion = policy.getDataVersion();
//        String policyStatus = policy.getData().getStatus().value();
//        String policyId = policy.getId();
//        defaultLogger.debug(" buildPolicyOperationMap processing policy: " + policyId);
//        if (policyStatus.equalsIgnoreCase(Status.ACTIVE.toString()) && policyDataVersionMap.containsKey(policyId)
//                &&  policyVersion > policyDataVersionMap.get(policyId)) {
//
//            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.UPDATE));
//            policyDataVersionMap.remove(policyId);
//        } else if (policyStatus.equalsIgnoreCase(Status.ACTIVE.toString()) && policyDataVersionMap.
//        containsKey(policyId)
//                && policyVersion == policyDataVersionMap.get(policyId)) {
//
//            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.IGNORE));
//        } else if (policyStatus.equalsIgnoreCase(Status.INACTIVE.toString())
//                && policyDataVersionMap.containsKey(policyId)) {
//
//            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.DELETE));
//        } else if (policyStatus.equalsIgnoreCase(Status.INACTIVE.toString())
//                && !policyDataVersionMap.containsKey(policy.getId())) {
//
//            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.IGNORE));
//        } else {
//            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.CREATE));
//        }
//    }


    private static OpaOperation buildPolicyOperationMap(AuthorizationManagerReadPolicyResponseV1 policy) {
        Assert.notNull(policy);
        int policyVersion = policy.getDataVersion();
        String policyStatus = policy.getData().getStatus().value();
        String policyId = policy.getId();
        defaultLogger.debug(" buildPolicyOperationMap processing policy: " + policyId);
        OpaOperation operation;
        if (policyStatus.equalsIgnoreCase(Status.ACTIVE.toString()) && policyDataVersionMap.containsKey(policyId)
                &&  policyVersion > policyDataVersionMap.get(policyId)) {
            policyDataVersionMap.remove(policyId);
            operation = OpaOperation.UPDATE;
        } else if (policyStatus.equalsIgnoreCase(Status.ACTIVE.toString()) && policyDataVersionMap.containsKey(policyId)
                && policyVersion == policyDataVersionMap.get(policyId)) {
            operation = OpaOperation.IGNORE;
        } else if (policyStatus.equalsIgnoreCase(Status.INACTIVE.toString())
                && policyDataVersionMap.containsKey(policyId)) {
            operation = OpaOperation.DELETE;
        } else if (policyStatus.equalsIgnoreCase(Status.INACTIVE.toString())
                && !policyDataVersionMap.containsKey(policy.getId())) {
            operation = OpaOperation.IGNORE;
        } else {
            operation = OpaOperation.CREATE;
        }
        return operation;
    }

    private static Pair<AuthorizationManagerPolicyV1, OpaOperation> createPolicyOperationPair(
            AuthorizationManagerReadPolicyResponseV1 responseV1) {
        AuthorizationManagerPolicyV1 policy = buildPolicyObject(responseV1);
        OpaOperation op =  buildPolicyOperationMap(responseV1);
        return Pair.of(policy, op);
    }

    /**
     *
     * @param readResult read response of reading a policy
     * @return Policy object
     */
    private static AuthorizationManagerPolicyV1 buildPolicyObject(AuthorizationManagerReadPolicyResponseV1 readResult) {
        defaultLogger.debug("buildPolicyObject processing id " + readResult.getId());
        return new AuthorizationManagerPolicyV1()
                .withId(readResult.getId())
                .withCreatedByUserId(readResult.getCreatedByUserId())
                .withCreationDateTime(readResult.getCreationDateTime())
                .withLastUpdatedByUserId(readResult.getLastUpdatedByUserId())
                .withLastUpdatedDateTime(readResult.getLastUpdatedDateTime())
                .withObjectType(readResult.getObjectType())
                .withSchemaId(readResult.getSchemaId())
                .withOwningModule(readResult.getOwningModule())
                .withDataVersion(readResult.getDataVersion())
                .withData(
                        new Data()
                                .withName(readResult.getData().getName())
                                .withContent(readResult.getData().getContent())
                                .withPolicyType(Data.PolicyType.fromValue(readResult.getData().getPolicyType().value()))
                                .withEnforcementPoint(Optional.ofNullable(readResult.getData().getEnforcementPoint())
                                        .map(policyEnforcementPoint -> Data.EnforcementPoint
                                                .fromValue(policyEnforcementPoint.value()))
                                        .orElse(null))
                                .withStatus(Optional.ofNullable(readResult.getData().getStatus())
                                        .map(policyStatus -> Data.Status.fromValue(policyStatus.value()))
                                        .orElse(Data.Status.INACTIVE)));
    }

    /**
     *
     * @param policies currently loaded policies map
     * @param opaOperationMap Map of operation to be performed on loaded policies.
     * @return Completable
     */
    private static Completable updateOpa(Map<String, AuthorizationManagerPolicyV1> policies,
                                         Map<String,Pair<Integer,OpaOperation>> opaOperationMap) {

        if (opaOperationMap.size() == 0) {
            defaultLogger.debug("No policies to update");
        }

        opaOperationMap.forEach((id, value) -> {
            if (value.getRight().equals(OpaOperation.CREATE) || value.getRight().equals(OpaOperation.UPDATE)) {
                createUpdatePolicy(policies.get(id));
            } else if (value.getRight().equals(OpaOperation.DELETE)) {
                deletePolicy(policies.get(id));
            } else {
                defaultLogger.debug(String.format("Policy with id: %s get ignored from OPA engine", id));
            }
        });
        return Completable.complete();
    }

    private static Single<JsonObject> updateOpa(AuthorizationManagerPolicyV1 policy, OpaOperation operation) {
        if (operation .equals(OpaOperation.CREATE) || operation.equals(OpaOperation.UPDATE)) {
            return createUpdatePolicy(policy);
        } else if (operation.equals(OpaOperation.DELETE)) {
            return deletePolicy(policy);
        } else {
            defaultLogger.debug("Policy with id {} get ignored from OPA engine",policy.getId());
            return Single.just(new JsonObject());
        }
    }

    /**
     * Create if doesn't exist in OPA or update the existing with new content.
     * @param policy policy object
     */
    private static Single<JsonObject> createUpdatePolicy(AuthorizationManagerPolicyV1 policy) {
        defaultLogger.debug("createUpdatePolicy(): for policy {}", policy.getId());
        String packageName = policy.getData().getPolicyType() + "." + policy.getData().getName();
        return opaClient.createUpdatePolicy(packageName, policy.getData().getContent())
                .doOnSuccess(id -> {
                    defaultLogger.debug("Policy successfully loaded into opa");
                    policyDataVersionMap.put(policy.getId(), policy.getDataVersion());
                    currentPolicies.put(policy.getId(), policy.getData().getPolicyType().value()
                            + "." + policy.getData().getName());
                })
                .doOnError(err -> defaultLogger.error("Error inserting policy : " + policy.getId() + " into OPA "
                        + err));
    }

    /**
     * Delete the policy from OPA.
     * @param policy policy object
     */
    private static Single<JsonObject> deletePolicy(AuthorizationManagerPolicyV1 policy) {
        Assert.notNull(policy);
        defaultLogger.debug("deletePolicy(): for policy id {}", policy.getId());
        String packageName = policy.getData().getPolicyType() + "." + policy.getData().getName();
        return opaClient.deletePolicy(packageName)
                .doOnSuccess(id -> {
                    policyDataVersionMap.remove(policy.getId());
                    defaultLogger.debug("Policy removed from OPA engine");
                })
                .doOnError(err -> defaultLogger.error("Error in deleting policy:  " + packageName + err));
    }
}
