package com.tracelink.dnp.sdk.authzclient.policy;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.authorizationmanager.policyv1.AuthorizationManagerPolicyV1;
import com.tracelink.dnp.pojos.authorizationmanager.policyv1.Data;
import com.tracelink.dnp.pojos.authorizationmanager.queryapplicationownspolicyresponsev1.AuthorizationManagerQueryApplicationOwnsPolicyResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.queryapplicationownspolicyv1.AuthorizationManagerQueryApplicationOwnsPolicyV1;
import com.tracelink.dnp.pojos.authorizationmanager.readpolicyresponsev1.AuthorizationManagerReadPolicyResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.readpolicyv1.AuthorizationManagerReadPolicyV1;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.utils.AuthQueryUtils;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.jsonwebtoken.lang.Assert;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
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
    private static final String QUERY_APPLICATION_POLICY = "authorization-manager:query-applicationOwnsPolicy:v1";
    private static final String READ_POLICY_ADDR = "authorization-manager:read-policy:v1";
    private static String applicationId;
    private static Map<String, String> currentPolicies = new HashMap<>();
    private static Map<String, Integer> policyDataVersionMap = new HashMap<>();
    private static Long loadingInterval;
    private static ContextLogger defaultLogger;
    private static final String QUERY_SCHEMA_ID = "authorization-manager:applicationOwnsPolicy:v1.json";
    private static final String AUTHORIZATION_MANAGER_APP_NAME = "authorization-manager";
    private static String applicationName;
    private static Map<String, AuthorizationManagerPolicyV1> currentlyLoadedPolicies = new HashMap<>();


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

    private TLPolicyLoader(Vertx ver, Integer opaClientPort,String appId, Long interval,
                           ContextLogger logger, String appName) {
        defaultLogger = logger;
        vertx = ver;
        opaClient = new TLOpaClient(opaClientPort, vertx);
        applicationId = appId;
        loadingInterval = interval;
        applicationName = appName;
    }

    public static Map<String, String> getCurrentPolicies() {
        return currentPolicies;
    }

    public static void addCurrentPolicies(Map<String, String> currentPolicies) {
        defaultLogger.info("Currently setting the policies: " + currentPolicies.size());
        TLPolicyLoader.currentPolicies.putAll(currentPolicies);
    }

    /**
     * init policyLoader by setting context
     * @param vertx - The vertx
     * @param opaClientPort - The port number of opa web client
     * @param appId - current application id for which policies to be loaded from auth-manager
     * @param delay time interval between polling calls to authorization-manager for policy updates
     * @param defaultLogger default logger
     * @param appName application name
     * @return policyLoader instance
     */
    public static TLPolicyLoader init(Vertx vertx, Integer opaClientPort, String appId, Long delay,
                                      ContextLogger defaultLogger, String appName) {
        tlPolicyLoader = new TLPolicyLoader(vertx, opaClientPort, appId, delay, defaultLogger, appName);
        return tlPolicyLoader;
    }

    /**
     *
     * @return policyloader
     */
    public static TLPolicyLoader getTlPolicyLoader() {
        if (tlPolicyLoader == null) {
            defaultLogger.error("PolicyLoader not initialized");
            return null;
        }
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
        return currentPolicies
                .values()
                .stream()
                .filter(pName -> pName.endsWith(policyName))
                .collect(Collectors.toList());
    }

    /**
     * invokes the periodic polling and loading of policies for application.
     * @param context context
     * @return completable
     */
    public Completable startPolicyLoading(Context context) {
        vertx.setPeriodic(loadingInterval, ar -> periodicPolling(context).subscribe());
        return Completable.complete();
    }

    /**
     * performs querying authorization for application policies, parsing result , fetching policies and building
     * operations based on the status of the policy
     * @return completable
     */
    private Completable periodicPolling(Context context) {
        String applicationOwnsPolicyQuery = AuthQueryUtils.getQuery(QUERY_SCHEMA_ID,applicationId).toString();
        return Json.decodeValue(applicationOwnsPolicyQuery, AuthorizationManagerQueryApplicationOwnsPolicyV1.class)
                .map(Single::just)
                .getOrElseGet(Single::error)
                .flatMap(query -> TLPolicyLoader.queryApplicationOwnsPolicies(query, context))
                .flatMap(s -> Single.fromCallable(() -> handleResponse(s)))
                .flatMap(x -> TLPolicyLoader.readPolicies(x, context))
                .flatMapCompletable(TLPolicyLoader::buildResult);
    }

    /**
     *
     * @param queryRequest input query request for the relationship appOwnsPolicy in authorization-manager.
     * @return response consisting of the query results, containing all linked policy ids to this application.
     */
    private static Single<AuthorizationManagerQueryApplicationOwnsPolicyResponseV1> queryApplicationOwnsPolicies(
            AuthorizationManagerQueryApplicationOwnsPolicyV1 queryRequest, Context context) {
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
    private static Single<List<AuthorizationManagerReadPolicyResponseV1>> readPolicies(List<String> policyIds,
                                                                                       Context context) {
        defaultLogger.debug("read policies: " + policyIds.size());
        if (policyIds.size() > 0) {
            var readPolicies = policyIds.stream()
                    .map(policyId -> new AuthorizationManagerReadPolicyV1().withId(policyId))
                    .map(readRequest -> Single.just(readRequest)
                            .observeOn(Schedulers.io())
                            .flatMap(rr -> context.client().events()
                                    .sendRx(READ_POLICY_ADDR, AUTHORIZATION_MANAGER_APP_NAME, context, readRequest,
                                            AuthorizationManagerReadPolicyResponseV1.class))
                            .doOnError(e -> context.log().error("Failed to read policy", e))
                    )
                    .collect(Collectors.toList());

            List<AuthorizationManagerReadPolicyResponseV1> output = Lists.newArrayList();
            return Single.merge(readPolicies)
                    .observeOn(Schedulers.computation())
                    .collect(() -> output, List::add);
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
            Map<String, Pair<Integer,OpaOperation>> opMap = policies.stream()
                    .flatMap(policy -> {
                        currentPolicies.put(policy.getId(), policy.getData().getPolicyType().value()
                                + "." + policy.getData().getName());
                        currentlyLoadedPolicies.put(policy.getId(), buildPolicyObject(policy));
                        return buildPolicyOperationMap(policy).entrySet().stream();
                    })
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
            return updateOpa(currentlyLoadedPolicies, opMap);
        } else {
            defaultLogger.debug("No policies to process");
        }
        return Completable.complete();
    }

    private static Map<String, Pair<Integer,OpaOperation>>
            buildPolicyOperationMap(AuthorizationManagerReadPolicyResponseV1 policy) {
        Assert.notNull(policy);
        int policyVersion = policy.getDataVersion();
        String policyStatus = policy.getData().getStatus().value();
        String policyId = policy.getId();
        var opMap = new HashMap<String, Pair<Integer,OpaOperation>>();
        defaultLogger.debug(" buildPolicyOperationMap processing policy: " + policyId);
        if (policyStatus.equalsIgnoreCase(Status.ACTIVE.toString()) && policyDataVersionMap.containsKey(policyId)
                &&  policyVersion > policyDataVersionMap.get(policyId)) {

            opMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.UPDATE));
            policyDataVersionMap.remove(policyId);
        } else if (policyStatus.equalsIgnoreCase(Status.ACTIVE.toString()) && policyDataVersionMap.containsKey(policyId)
                && policyVersion == policyDataVersionMap.get(policyId)) {

            opMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.IGNORE));
        } else if (policyStatus.equalsIgnoreCase(Status.INACTIVE.toString())
                && policyDataVersionMap.containsKey(policyId)) {

            opMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.DELETE));
        } else if (policyStatus.equalsIgnoreCase(Status.INACTIVE.toString())
                && !policyDataVersionMap.containsKey(policy.getId())) {

            opMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.IGNORE));
        } else {
            opMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.CREATE));
        }
        return opMap;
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

        var operationsList = opaOperationMap.entrySet().stream().map(entry -> {
            var id = entry.getKey();
            var value = entry.getValue();
            if (value.getRight().equals(OpaOperation.CREATE) || value.getRight().equals(OpaOperation.UPDATE)) {
                return createUpdatePolicy(policies.get(id)).ignoreElement();
            } else if (value.getRight().equals(OpaOperation.DELETE)) {
                return deletePolicy(policies.get(id)).ignoreElement();
            } else {
                defaultLogger.debug("Policy with id {} get ignored from OPA engine", id);
                return Completable.complete();
            }
        })
                .collect(Collectors.toList());

        return Completable.merge(operationsList);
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
                    defaultLogger.debug("Policy successfully loaded into opa {}", policy.getId());
                    policyDataVersionMap.put(policy.getId(), policy.getDataVersion());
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


    /**
     *
     * @return completable
     */
    public static Completable initializePolicyMapFromOpa() {
        defaultLogger.debug("Initial size of currentPolicyMap", currentPolicies.size());
        if (applicationName.equalsIgnoreCase("authorization-manager") && currentPolicies.size() == 0) {
            defaultLogger.debug("Going to fetch policies from OPA");
            return opaClient.getAllPolicies()
                    .doOnError(err -> defaultLogger.error("Error in calling OPA client", err))
                    .flatMap(OpaUtils::parsePolicies)
                    .doOnError(err -> defaultLogger.error("Failed to fetch policies from OPA", err))
                    .doOnSuccess(resp -> {
                        defaultLogger.debug("loaded policies from OPA: " + resp.size());
                        TLPolicyLoader.addCurrentPolicies(resp);
                    })
                    .ignoreElement();
        } else {
            defaultLogger.debug("currentPolicies map size is not zero, or app is not authorization manager");
            return Completable.complete();
        }
    }
}
