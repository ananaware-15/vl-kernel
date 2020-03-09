package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.authorizationmanager.policyv1.AuthorizationManagerPolicyV1;
import com.tracelink.dnp.pojos.authorizationmanager.policyv1.Data;
import com.tracelink.dnp.pojos.authorizationmanager.queryapplicationownspolicyresponsev1.AuthorizationManagerQueryApplicationOwnsPolicyResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.queryapplicationownspolicyresponsev1.Document;
import com.tracelink.dnp.pojos.authorizationmanager.queryapplicationownspolicyv1.AuthorizationManagerQueryApplicationOwnsPolicyV1;
import com.tracelink.dnp.pojos.authorizationmanager.readpolicyresponsev1.AuthorizationManagerReadPolicyResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.readpolicyv1.AuthorizationManagerReadPolicyV1;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.api.database.query.Filters.equal;
import static com.tracelink.dnp.api.database.query.Filters.query;

public class TLPolicyLoader {

    private static Logger logger = LoggerFactory.getLogger(TLPolicyLoader.class);
    private static TLPolicyLoader tlPolicyLoader = null;
    private static TLOpaClient opaClient = null;
    private static Vertx vertx = null;
    private static Context context;
    private static final String QUERY_APPLICATION_POLICY = "authorization-manager:query-applicationOwnsPolicy:v1";
    private static final String READ_POLICY_ADDR = "authorization-manager:read-policy:v1";
    private static String applicationId;
    private static Map<String,AuthorizationManagerPolicyV1> currentlyLoadedPolicies = new HashMap<>();
    private static Map<String,Pair<Integer,OpaOperation>> opaPolicyOperationMap;
    private static Map<String,Integer> policyDataVersionMap = new HashMap<>();
    private static Long loadingInterval;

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

    private TLPolicyLoader(Context con, Vertx ver, Integer opaClientPort,String appId, Long interval) {
        vertx = ver;
        opaClient = new TLOpaClient(opaClientPort, vertx);
        context = con;
        applicationId = appId;
        loadingInterval = interval;
    }

    /**
     * get instance of initialized policy loader
     * @return policyLoader instance
     */
    public TLPolicyLoader getInstance() {
        if (tlPolicyLoader == null) {
            throw new AssertionError("You have to init first");
        }
        return tlPolicyLoader;
    }

    /**
     * init policyLoader by setting context
     * @param context - The context for init
     * @param vertx - The vertx
     * @param opaClientPort - The port number of opa web client
     * @param appId - current application id for which policies to be loaded from auth-manager
     * @param delay time interval between polling calls to authorization-manager for policy updates
     * @return policyLoader instance
     */
    public static TLPolicyLoader init(Context context, Vertx vertx, Integer opaClientPort, String appId, Long delay) {
        tlPolicyLoader = new TLPolicyLoader(context, vertx, opaClientPort, appId, delay);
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
        return currentlyLoadedPolicies
                .values()
                .stream()
                .filter(policyV1 -> {
                    String fullName = policyV1.getData().getPolicyType() + "." + policyV1.getData().getName();
                    return fullName.endsWith(policyName);
                })
                .map(policyV1 -> policyV1.getData().getPolicyType() + "." + policyV1.getData().getName())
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
        String applicationOwnsPolicyQuery = String.format("{\"predicates\":[{\"type\":\"PREDICATE\","
                + "\"logicalOperator\":"
                + "\"TRUE\",\"clauses\":[{\"type\":\"TERM\",\"comparisonOperator\":\"EQ\",\"schemaId\":"
                + "\"authorization-manager:applicationOwnsPolicy:v1.json\",\"attributeName\":\"indexFromId\","
                + "\"constants\":[\"%s\"]}]}],"
                + "\"maximumResults\":1000,\"pagingInfo\":\"\",\"keyFormat\":\"OBJECT_ID\"}", applicationId);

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
        logger.debug("In queryApplicationOwnsPolicies .. ");
        return Try.of(() ->
                context.client().events().sendRx(QUERY_APPLICATION_POLICY, context, queryRequest,
                        AuthorizationManagerQueryApplicationOwnsPolicyResponseV1.class)
                        .doOnSuccess(res -> {
                            if (res.getDocuments() != null) {
                                logger.info("Retrieved " + res.getDocuments().size()
                                        + " policies from authorization-manager");
                            }
                        })
                        .doOnError(err -> {
                            logger.error("Error occurred retrieving policies from authorization-manager.Error: "
                                    + err.getMessage());
                        })
                        .onErrorResumeNext(err -> Single.error(
                                new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, err.getMessage())
                        ))).getOrElseGet(Single::error);
    }

    /**
     *
     * @param queryResult handle the result of appOwnsPolicy query and return the list of policy ids.
     * @return List of all the policies that belongs to the queried application.
     */
    private static List<String> handleResponse(AuthorizationManagerQueryApplicationOwnsPolicyResponseV1 queryResult) {
        logger.debug("In handleResponse parsing query result to build policy list... ");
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

        return Observable.fromIterable(policyIds)
                .map(policyId -> new AuthorizationManagerReadPolicyV1().withId(policyId))
                .flatMapSingle(readRequest -> context.client().events().sendRx(READ_POLICY_ADDR, context, readRequest,
                        AuthorizationManagerReadPolicyResponseV1.class))
                .doOnError(err -> logger.error("failed to retrieve policy for id: " + err.getMessage()))
                .toList();
    }

    /**
     * Build a list of currently loaded polices and operationMap for OPA operation to be performed on policy
     * @param policies list of policies
     * @return Completable
     */
    private static Completable buildResult(List<AuthorizationManagerReadPolicyResponseV1> policies) {
        policies.forEach(
                policy -> {
                    currentlyLoadedPolicies.put(policy.getId(),getPolicy(policy));
                    buildPolicyOperationMap(policy);
                });

        updateOpa(currentlyLoadedPolicies,opaPolicyOperationMap);
        return Completable.complete();
    }

    /**
     * Based on policy status and version, map an operation to be performed in OPA
     * @param policy policy
     */
    private static void buildPolicyOperationMap(AuthorizationManagerReadPolicyResponseV1 policy) {
        int policyVersion = policy.getDataVersion();
        String policyStatus = policy.getData().getStatus().value();
        String policyId = policy.getId();

        if (policyStatus.equalsIgnoreCase(Status.ACTIVE.toString()) && policyDataVersionMap.containsKey(policyId)
                &&  policyVersion > policyDataVersionMap.get(policyId)) {

            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.UPDATE));
            policyDataVersionMap.remove(policyId);
        } else if (policyStatus.equalsIgnoreCase(Status.ACTIVE.toString()) && policyDataVersionMap.containsKey(policyId)
                && policyVersion == policyDataVersionMap.get(policyId)) {

            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.IGNORE));
        } else if (policyStatus.equalsIgnoreCase(Status.INACTIVE.toString())
                && policyDataVersionMap.containsKey(policyId)) {

            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.DELETE));
           // policyDataVersionMap.remove(policyId);
        } else if (policyStatus.equalsIgnoreCase(Status.INACTIVE.toString())
                && !policyDataVersionMap.containsKey(policy.getId())) {

            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.IGNORE));
        } else {
            opaPolicyOperationMap.put(policy.getId(), Pair.of(policyVersion,OpaOperation.CREATE));
        }
    }

    /**
     *
     * @param readResult read response of reading a policy
     * @return Policy object
     */
    private static AuthorizationManagerPolicyV1 getPolicy(AuthorizationManagerReadPolicyResponseV1 readResult) {
        logger.info("In getPolicy create a policy object from read response... ");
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
                                .withEnforcementPoint(Data.EnforcementPoint.fromValue(
                                        readResult.getData().getEnforcementPoint().value()))
                                .withStatus(Data.Status.fromValue(readResult.getData().getStatus().value())));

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
            logger.info("No policies to update");
        }

        logger.info("Came to perform operation again with size: " + opaOperationMap.size());
        opaOperationMap.forEach((id, value) -> {
            if (value.getRight().equals(OpaOperation.CREATE) || value.getRight().equals(OpaOperation.UPDATE)) {
                createUpdatePolicy(policies.get(id));
            } else if (value.getRight().equals(OpaOperation.DELETE)) {
                deletePolicy(policies.get(id));
            } else {
                logger.debug(String.format("Policy with id: %s get ignored from OPA engine", id));
            }
        });
        return Completable.complete();
    }

    /**
     * Create if doesn't exist in OPA or update the existing with new content.
     * @param policy policy object
     */
    private static void createUpdatePolicy(AuthorizationManagerPolicyV1 policy) {
        logger.debug("createUpdatePolicy: start createUpdate policy: " + policy.getData().getName());

        String packageName = policy.getData().getPolicyType() + "." + policy.getData().getName();
        opaClient.createUpdatePolicy(packageName, policy.getData().getContent())
                .map(resp -> {
                    if (resp.toString().equals(TLOpaClient.EMPTY_OPA_RESPONSE)) {
                        return packageName;
                    } else {
                        return new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR,
                                String.format("Failed to store policy %s into OPA. Error %s", packageName,
                                        resp.toString()));
                    }
                })
                .doOnSuccess(id -> {
                    logger.debug("Policy with id: " + id + " get inserted/updated into OPA engine");
                    policyDataVersionMap.put(policy.getId(), policy.getDataVersion());
                })
                .doOnError(err -> logger.error("Error occurred during create/update of policy with id: "
                        + policy.getId() + " into OPA. Error: " + err.getMessage()))
                .subscribe();
    }

    /**
     * Delete the policy from OPA.
     * @param policy policy object
     */
    private static void deletePolicy(AuthorizationManagerPolicyV1 policy) {

        logger.debug("deletePolicy: start delete policy: " + policy.getId());

        String packageName = policy.getData().getPolicyType() + "." + policy.getData().getName();
        opaClient.deletePolicy(packageName)
                .map(resp -> {
                    if (resp.toString().equals(TLOpaClient.EMPTY_OPA_RESPONSE)) {
                        return packageName;
                    } else {
                        return new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR,
                                String.format("Failed to delete policy %s from OPA. Error %s", packageName,
                                        resp.toString()));
                    }
                })
                .doOnSuccess(id -> {
                    policyDataVersionMap.remove(id);
                    logger.debug("Policy with id: " + packageName + " get removed from OPA engine");
                })
                .doOnError(err -> logger.error("Error occurred during delete policy with id: "
                        + packageName + " into OPA engine. Error: " + err.getMessage()))
                .subscribe();
    }
}
