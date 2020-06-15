package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.authorizationmanager.getpoliciesforapplicationresponsev1.AuthorizationManagerGetPoliciesForApplicationResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.getpoliciesforapplicationresponsev1.Policy;
import com.tracelink.dnp.pojos.authorizationmanager.getpoliciesforapplicationv1.AuthorizationManagerGetPoliciesForApplicationV1;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.lang.Assert;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class TLPolicyLoader {

    private static TLPolicyLoader tlPolicyLoader = null;
    private static TLOpaClient opaClient = null;
    private static Vertx vertx = null;
    private static final String GET_ALL_POLICY_ADDR = "authorization-manager:get-policies-for-application:v1";
    private static String applicationId;
    private static Map<String, String> currentPolicies = new HashMap<>();
    private static Map<String, Integer> policyDataVersionMap = new HashMap<>();
    private static Long loadingInterval;
    private static ContextLogger defaultLogger;
    private static final String NAME_DELIMITER = ".";
    private static final String AUTHORIZATION_MANAGER_APP_NAME = "authorization-manager";
    private static String applicationName;
    private static Map<String, Policy> currentlyLoadedPolicies = new HashMap<>();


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
        vertx.setPeriodic(loadingInterval, ar -> periodicPolling(context));
        periodicPolling(context);
        return Completable.complete();
    }

    /**
     * performs querying authorization for application policies, parsing result , fetching policies and building
     * operations based on the status of the policy
     */
    private void periodicPolling(Context context) {
        getAllPolicies(applicationId, context)
                .flatMapCompletable(TLPolicyLoader::buildResult)
                .subscribe(
                        () -> defaultLogger.trace("Successfully polled authorization-manager for policies"),
                        err -> defaultLogger.error("Error in polling for policy updates", err));
    }

    private static Single<AuthorizationManagerGetPoliciesForApplicationResponseV1> getAllPolicies(
            String applicationIdentifier, Context context) {
        defaultLogger.debug("Get policy for application: " + applicationIdentifier);

        var readRequest = new AuthorizationManagerGetPoliciesForApplicationV1();
        readRequest.setApplicationIdentifier(applicationIdentifier);

        return Try.of(() -> context.client().events()
                .sendRx(GET_ALL_POLICY_ADDR, AUTHORIZATION_MANAGER_APP_NAME, context, readRequest,
                        AuthorizationManagerGetPoliciesForApplicationResponseV1.class)
                .doOnSuccess(resp -> context.log().debug("Successfully retrieved {} policies: ",
                        resp.getPolicies().size()))
                .doOnError(e -> context.log().error("Failed to read policies: ", e)))
                .getOrElseGet(Single::error);
    }

    private static Completable buildResult(AuthorizationManagerGetPoliciesForApplicationResponseV1 getPolicyResponse) {
        defaultLogger.debug("buildResult(): total policies" + getPolicyResponse.getPolicies().size());
        List<Policy> policies = getPolicyResponse.getPolicies();
        if (!policies.isEmpty()) {
            Map<String, Pair<Integer,OpaOperation>> opMap = policies.stream()
                    .flatMap(policy -> {
                        Try.ofNullable(policy.getPolicy())
                                .onSuccess(p -> {
                                    currentPolicies.put(policy.getId(), policy.getPolicy().getPolicyType().value()
                                            + NAME_DELIMITER + policy.getPolicy().getName());
                                    currentlyLoadedPolicies.put(policy.getId(), policy);
                                });
                        return buildPolicyOperationMap(policy).entrySet().stream();
                    })
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
            return updateOpa(currentlyLoadedPolicies, opMap);
        } else {
            defaultLogger.debug("No policies to process");
        }
        return Completable.complete();
    }



    private static Map<String, Pair<Integer,OpaOperation>> buildPolicyOperationMap(Policy policy) {
        int policyVersion = policy.getDataVersion();
        String policyStatus = policy.getPolicy().getStatus().value();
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
     * @param policies currently loaded policies map
     * @param opaOperationMap Map of operation to be performed on loaded policies.
     * @return Completable
     */
    private static Completable updateOpa(Map<String, Policy> policies,
                                         Map<String,Pair<Integer,OpaOperation>> opaOperationMap) {

        if (opaOperationMap.size() == 0) {
            defaultLogger.debug("No policies to update");
        }

        return Observable.fromIterable(opaOperationMap.entrySet())
                .observeOn(Schedulers.io())
                .flatMapSingle(entry -> {
                    var id = entry.getKey();
                    var value = entry.getValue();
                    if (value.getRight().equals(OpaOperation.CREATE) || value.getRight().equals(OpaOperation.UPDATE)) {
                        return createUpdatePolicy(policies.get(id));
                    } else if (value.getRight().equals(OpaOperation.DELETE)) {
                        return deletePolicy(policies.get(id));
                    } else {
                        defaultLogger.debug("Policy with id {} get ignored from OPA engine", id);
                        return Single.just("");
                    }
                })
                .toList()
                .ignoreElement();
    }

    /**
     * Create if doesn't exist in OPA or update the existing with new content.
     * @param policy policy object
     */
    private static Single<JsonObject> createUpdatePolicy(Policy policy) {
        defaultLogger.debug("createUpdatePolicy(): for policy {}", policy.getId());
        String packageName = policy.getPolicy().getPolicyType() + "." + policy.getPolicy().getName();
        return opaClient.createUpdatePolicy(packageName, policy.getPolicy().getContent())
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
    private static Single<JsonObject> deletePolicy(Policy policy) {
        Assert.notNull(policy);
        defaultLogger.debug("deletePolicy(): for policy id {}", policy.getId());
        String packageName = policy.getPolicy().getPolicyType() + "." + policy.getPolicy().getName();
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
