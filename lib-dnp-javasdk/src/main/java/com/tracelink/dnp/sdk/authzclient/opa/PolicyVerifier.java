package com.tracelink.dnp.sdk.authzclient.opa;

import com.google.common.base.Splitter;
import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.math.NumberUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class PolicyVerifier {
    private static final String OPA_RESPONSE_KEY = "result";
    private static final String ASSIGNED_EP_POLICY_EVAL_RESULT_KEY = "assigned_ep_policy_eval_result";
    private static final JsonObject EMPTY_JSON = new JsonObject();
    private static final String SOLUTION_ID_OPA_VERIFY = "solutionIdOpaVerify";
    private static final String SOLUTION_ID_OPA_EVALUATE = "solutionIdOpaEvaluate";
    private static final String NULL_SOLUTION_ID_ERROR = "Solution id cannot be null";
    private static final String NULL_SOLUTION_ID_ALLOW =
            "The app doesn't have a Solution ID yet, but permitting request.";

    static final String ALLOW_KEY = "allow";

    private static final JsonObject DEFAULT_ALLOW_RESULT = new JsonObject().put(ALLOW_KEY, true);
    private final TLOpaClient opaClient;
    private InternalVerifier internalVerifier;

    /**
     * @param vertx vertx Instance
     */
    public PolicyVerifier(Vertx vertx) {
        var client = new TLOpaClientImpl(vertx);
        this.opaClient = CircuitBreakerProxy.newProxyInstance(client, TLOpaClient.class, "opa");
        this.internalVerifier = new StartupVerifier(this);
    }

    /**
     * @param opaInput          the opa input
     * @param solutionId        the solution id
     * @param enforcementPoints the enforcement points names that have to be verified
     * @return a boolean representing if the verification resulted in allow or denied action
     */
    public Single<Boolean> verify(DnpOpaInput opaInput, String solutionId, String... enforcementPoints) {
        var policyNamesList = Lists.newArrayList(enforcementPoints);
        opaInput.getLogger().addContextParam(SOLUTION_ID_OPA_VERIFY, solutionId);
        return internalVerifier.verify(opaInput, solutionId, policyNamesList)
                .doOnEvent((res, ex) -> opaInput.getLogger().removeContextParam(SOLUTION_ID_OPA_VERIFY));
    }

    /**
     * @param opaInput         the opa input
     * @param solutionId       the solution id
     * @param enforcementPoint the enforcement point name that has to be evaluated
     * @return a JsonObject representing the opa evaluation result
     */
    public Single<JsonObject> evaluate(DnpOpaInput opaInput, String solutionId, String enforcementPoint) {
        opaInput.getLogger().addContextParam(SOLUTION_ID_OPA_EVALUATE, solutionId);
        return evaluateMany(opaInput, solutionId, enforcementPoint)
                .map(evaluateResults -> evaluateResults.values().stream()
                        .findFirst()
                        .map(rawEvalResult -> rawEvalResult.put(OPA_RESPONSE_KEY, getPolicyEvalResult(rawEvalResult)))
                        .orElse(new JsonObject()))
                .doOnEvent((res, ex) -> opaInput.getLogger().removeContextParam(SOLUTION_ID_OPA_EVALUATE));
    }

    private Single<Map<String, JsonObject>> evaluateMany(DnpOpaInput opaInputJson,
                                                         String solutionId,
                                                         String... enforcementPoints) {
        return internalVerifier.evaluate(opaInputJson, solutionId, Arrays.asList(enforcementPoints.clone()));
    }

    private static JsonObject getPolicyEvalResult(JsonObject rawEvalResult) {
        if (Objects.isNull(rawEvalResult)) {
            return EMPTY_JSON;
        }

        if (rawEvalResult.equals(DEFAULT_ALLOW_RESULT)) {
            return DEFAULT_ALLOW_RESULT;
        }

        return rawEvalResult.getJsonObject(OPA_RESPONSE_KEY, EMPTY_JSON)
                .getJsonObject(ASSIGNED_EP_POLICY_EVAL_RESULT_KEY, EMPTY_JSON);
    }

    private abstract static class InternalVerifier {
        static final String TOKEN_VERSION = "token_version";

        protected final PolicyVerifier parent;

        protected InternalVerifier(PolicyVerifier parent) {
            this.parent = parent;
        }

        Single<Boolean> verify(DnpOpaInput opaInput, String solutionId, List<String> enforcementPoints) {
            return this.evaluate(opaInput, solutionId, enforcementPoints)
                    .flatMap(opaResultsMap -> {
                                var opaResults = opaResultsMap.values();
                                boolean isAllowed = CollectionUtils.isNotEmpty(opaResults)
                                        && opaResults.stream()
                                        .map(PolicyVerifier::getPolicyEvalResult)
                                        .map(result -> Objects.nonNull(result)
                                                && !result.isEmpty()
                                                && result.getBoolean(ALLOW_KEY, false))
                                        .reduce(false, (bool1, bool2) -> bool1 || bool2);
                                if (!isAllowed) {
                                    return logPolicyVerifyDenied(opaInput, solutionId, opaResultsMap)
                                            .toSingleDefault(isAllowed);
                                }
                                return Single.just(isAllowed);
                            }
                    );
        }

        private Completable logPolicyVerifyDenied(DnpOpaInput opaInput, String solutionId,
                                                  Map<String, JsonObject> opaResponsesMap) {
            return parent.opaClient.getPoliciesRawContent(opaResponsesMap.values().stream()
                            .map(res -> res.at("result.assigned_ep_policy.orig", String.class))
                            .filter(Objects::nonNull)
                            .collect(Collectors.toList()))
                    .doOnError(error -> opaInput.getLogger()
                            .error("Failed to get policies content for enforcement points "
                                    + opaResponsesMap.keySet(), error))
                    .onErrorReturnItem(Map.of())
                    .doOnSuccess(policiesContents -> PolicyVerifier.logPolicyVerifyDenied(opaInput, solutionId,
                            opaResponsesMap, policiesContents, 14000))
                    .doOnError(error -> opaInput.getLogger().error("Logging opa results failed", error))
                    .ignoreElement()
                    .onErrorComplete();
        }

        Single<Map<String, JsonObject>> createDefaultAllowResults(List<String> enforcementPoints) {
            return Single.just(enforcementPoints.stream()
                    .collect(Collectors.toMap(ep -> ep, ep -> DEFAULT_ALLOW_RESULT)));
        }

        abstract Single<Map<String, JsonObject>> evaluate(DnpOpaInput opaInputJson,
                                                          String solutionId, List<String> enforcementPoints);
    }

    static void logPolicyVerifyDenied(DnpOpaInput opaInput, String solutionId,
                                      Map<String, JsonObject> opaResponsesMap,
                                      Map<String, String> policiesContents, int opaInputMaxLengthPerLog) {
        var enforcementPoints = Lists.newArrayList(opaResponsesMap.keySet());
        var opaInputString = opaInput.toJson().getJsonObject("input")
                .put("enforcementPoint", enforcementPoints.size() == 1
                        ? enforcementPoints.get(0)
                        : new JsonArray(enforcementPoints))
                .encodePrettily().orElse(StringUtils.EMPTY);

        var prettyOpaResponses = opaResponsesMap.entrySet()
                .stream()
                .map(entry -> {
                    var ep = entry.getKey();
                    String resp = "";
                    if (!BooleanUtils.toBooleanDefaultIfNull(
                            entry.getValue().at("result.sol_check.app_has_solution", Boolean.class), false)) {
                        resp = "OPA does not have any data associated to solution " + solutionId
                                + " , verify if the solution is active.";
                    } else if (!BooleanUtils.toBooleanDefaultIfNull(
                            entry.getValue().at("result.sol_check.solution_has_ep", Boolean.class), false)) {
                        resp = "The enforcement point " + ep + " is not part of the solution " + solutionId
                                + " , verify if the solution is up to date.";
                    } else if (StringUtils.isBlank(
                            entry.getValue().at("result.assigned_ep_policy.orig", String.class))) {
                        resp = "Solution " + solutionId + " does not have a policy mapping for enforcement point " + ep;
                    }

                    if (StringUtils.isNotEmpty(resp)) {
                        resp += "\nSee below the actual opa response:\n";
                    }
                    resp += entry.getValue().encodePrettily().orElse("");
                    return StringUtils.center(" " + ep + " ", 80, '*') + "\n" + resp + "";
                })
                .collect(Collectors.joining("\n\n"));
        var policiesContentsAsString = policiesContents.entrySet()
                .stream()
                .map(entry -> StringUtils.center(" " + entry.getKey() + " ", 80, '*') + "\n" + entry.getValue() + "")
                .collect(Collectors.joining("\n\n"));
        if (opaInputString.length() < opaInputMaxLengthPerLog) {
            opaInput.getLogger().warn(
                    "OPA policy verification denied for solutionId [{}] and enforcement points {}."
                            + " \nOpaInput: {} \nOpaResponses for enforcement points: \n{} \nPoliciesContents: \n{}",
                    solutionId, enforcementPoints, opaInputString, prettyOpaResponses, policiesContentsAsString);
        } else {
            var largeOpaInputId = DnpUtils.uuid();
            var opaInputParts = splitByNewLineAroundMaxLimit(opaInputString, opaInputMaxLengthPerLog);
            var opaPartsCount = opaInputParts.size();
            var opaInputMessage = String.format("The OpaInput is to large and is split into %d parts. "
                            + "Use the OpaInput id %s to find all its parts",
                    opaPartsCount, largeOpaInputId);
            opaInput.getLogger().warn(
                    "OPA policy verification denied for solutionId [{}] and enforcement points {}."
                            + " \nOpaInput: {} \nOpaResponses for enforcement points: {} \nPoliciesContents: \n{}",
                    solutionId, enforcementPoints, opaInputMessage, prettyOpaResponses, policiesContentsAsString);

            for (int i = 0; i < opaPartsCount; i++) {
                opaInput.getLogger().warn("OpaInput part {} of {} for OpaInput id {} \n{}",
                        i + 1, opaPartsCount, largeOpaInputId, opaInputParts.get(i));
            }
        }
    }

    static List<String> splitByNewLineAroundMaxLimit(String parsingString, int originalMaxLimit) {
        int maxLimit = originalMaxLimit - 1;
        List<String> result = new ArrayList<>();
        int lastMarkerIndexFromMaxLimit;
        while (StringUtils.length(parsingString) > maxLimit) {
            var commaIdx = StringUtils.lastIndexOf(parsingString, ",", maxLimit);
            var sbIdx = StringUtils.lastIndexOf(parsingString, "]", maxLimit);
            var cbIdx = StringUtils.lastIndexOf(parsingString, "}", maxLimit);
            lastMarkerIndexFromMaxLimit = NumberUtils.max(commaIdx, sbIdx, cbIdx);
            if (lastMarkerIndexFromMaxLimit < 0) {
                result.addAll(Lists.newArrayList(Splitter.fixedLength(maxLimit).split(parsingString)));
                return result;
            }
            result.add(StringUtils.substring(parsingString, 0, ++lastMarkerIndexFromMaxLimit));
            parsingString = StringUtils.substring(parsingString, lastMarkerIndexFromMaxLimit);
        }

        if (parsingString.length() <= maxLimit) {
            result.add(parsingString);
        }

        return result;
    }

    //this class is to allow the base apps(owned by Prometheus) to operate by default without policies
//until Authz builds the policies bundles for them and their opa containers downloads them.
    private class StartupVerifier extends InternalVerifier {

        private StartupVerifier(PolicyVerifier parent) {
            super(parent);
        }

        @Override
        public Single<Map<String, JsonObject>> evaluate(DnpOpaInput opaInput,
                                                        String solutionId, List<String> enforcementPoints) {
            var logger = opaInput.getLogger();
            opaInput.withSolutionId(solutionId);
            if (opaInput.isAppOwnedByPrometheus()
                    || opaInput.userBelongsToPrometheusCompany()
                    || opaInput.userHasSpecialPermission()) {
                if (StringUtils.isEmpty(solutionId)) {
                    logger.warn(NULL_SOLUTION_ID_ALLOW);
                    return createDefaultAllowResults(enforcementPoints);
                }
                return opaClient.isOpaReady()
                        .flatMap(isBundleActive -> {
                            if (isBundleActive) {
                                //opa now has policies so switching parent internal verifier to the default verifier
                                logger.info("Startup verifier found policies in OPA. "
                                        + "Switching to default policy verifier.");
                                parent.internalVerifier = new DefaultVerifier(this.parent);
                                return parent.internalVerifier.evaluate(opaInput, solutionId, enforcementPoints);
                            } else {
                                logger.warn("Startup verifier could not find an active bundle in OPA yet "
                                        + "therefore there are no policies.");
                                return createDefaultAllowResults(enforcementPoints);
                            }
                        })
                        .doOnError(error -> logger.error("Startup verifier failed ", error));
            }
            //the operating app is not owned by Prometheus therefore
            //switching parent internal verifier to the default verifier
            logger.info("Switching to default policy verifier");
            parent.internalVerifier = new DefaultVerifier(this.parent);
            return parent.internalVerifier.evaluate(opaInput, solutionId, enforcementPoints);
        }
    }

    private class DefaultVerifier extends InternalVerifier {

        private DefaultVerifier(PolicyVerifier parent) {
            super(parent);
        }

        /**
         * @param opaInput   the opa input.
         * @param solutionId the solution id.
         * @param eps        the enforcement points names list.
         * @return a list of opa evaluation results where each result is a json object.
         */
        @Override
        public Single<Map<String, JsonObject>> evaluate(DnpOpaInput opaInput,
                                                        String solutionId,
                                                        List<String> eps) {

            if (CollectionUtils.isEmpty(eps)) {
                return Single.error(new IllegalArgumentException("No enforcement points specified for evaluation"));
            }

            if (Objects.nonNull(opaInput)) {
                opaInput.withSolutionId(solutionId);
                if (StringUtils.isEmpty(solutionId)
                        && (opaInput.userBelongsToPrometheusCompany() || opaInput.userHasSpecialPermission())) {
                    opaInput.getLogger().warn(NULL_SOLUTION_ID_ALLOW);
                    return createDefaultAllowResults(eps);
                }

                if (eps.size() == 1 && opaInput.checkInternalSystemCall(eps.get(0))) {
                    opaInput.getLogger().info(() ->
                            String.format("Allowing %s Internal System request", eps.get(0)));
                    return createDefaultAllowResults(eps);
                }

                if (eps.size() == 1 && opaInput.isWorkflowCommonInvokedByThisApp(eps.get(0))) {
                    opaInput.getLogger().debug(() ->
                            String.format("Allowing %s workflow request", eps.get(0)));
                    return createDefaultAllowResults(eps);
                }

                if (eps.size() == 1 && opaInput.isTransactionWorkflowCommonInvokedByThisApp(eps.get(0))) {
                    opaInput.getLogger().debug(() ->
                            String.format("Allowing %s Transaction Workflow request", eps.get(0)));
                    return createDefaultAllowResults(eps);
                }

                if (eps.size() == 1 && opaInput.isSystemDebugInvokedByEnvManager(eps.get(0))) {
                    opaInput.getLogger().debug(() ->
                            String.format("Allowing %s system-module-debug request", eps.get(0)));
                    return createDefaultAllowResults(eps);
                }

                return validateAndInjectSolutionIdIntoOpaInput(opaInput, solutionId, eps)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(enforcementPoint -> evaluateSinglePolicy(enforcementPoint, opaInput))
                        .toMap(Pair::getKey, Pair::getValue);
            }
            return Single.error(new IllegalArgumentException("Opa input cannot be null"));
        }

        private Single<List<String>> validateAndInjectSolutionIdIntoOpaInput(DnpOpaInput opaInput,
                                                                             String solutionId,
                                                                             List<String> enforcementPoints) {
            if (StringUtils.isEmpty(solutionId)) {
                opaInput.getLogger()
                        .error("Detected attempt to evaluate a policy for an app that does not have a solution id");
                return Single.error(new IllegalArgumentException(NULL_SOLUTION_ID_ERROR));
            } else {
                return Single.just(enforcementPoints);
            }
        }

        private Single<Pair<String, JsonObject>> evaluateSinglePolicy(String enforcementPoint, DnpOpaInput opaInput) {
            return evaluatePolicy(enforcementPoint, opaInput, false)
                    .map(evalResponse -> Pair.of(enforcementPoint, evalResponse));
        }

        private Single<JsonObject> evaluatePolicy(String enforcementPoint, DnpOpaInput opaInput, boolean retried) {
            var opaInputJson = opaInput.toJson(enforcementPoint);
            String opaInputString = opaInputJson.toString();
            var logger = opaInput.getLogger();
            logger.debug("Evaluating OPA policy for enforcement point {} with input: {}",
                    enforcementPoint, opaInputString);
            return opaClient.queryEvaluatorWithInput(opaInputString)
                    .map(response -> {
                        if (Objects.isNull(response) || response.isEmpty()) {
                            logger.warn("Policy {} does not exist in OPA", enforcementPoint);
                        } else {
                            //result will be in the format of: {"result":{"allow": true, ...}}
                            logger.debug("OPA policy {} evaluation result: {}", enforcementPoint, response);
                        }
                        return response;
                    })
                    //TODO remove when all policies have been fixed to accommodate the new authz token v3 structure
                    .flatMap(response ->
                            retryEvaluateForOldPolicyIfNeeded(enforcementPoint, opaInput, response, retried));
        }

        //TODO remove when all policies have been fixed to accommodate the new authz token v3 structure
        private Single<JsonObject> retryEvaluateForOldPolicyIfNeeded(String enforcementPoint,
                                                                     DnpOpaInput opaInput,
                                                                     JsonObject opaResponse,
                                                                     boolean retried) {
            if (!retried && Objects.nonNull(opaResponse) && !opaResponse.isEmpty()) {
                var result = getPolicyEvalResult(opaResponse);
                if (Objects.nonNull(result) && !result.getBoolean(ALLOW_KEY, false)) {
                    if (!result.containsKey(TOKEN_VERSION)) {
                        opaInput.getLogger().info("Policy {} expects the principal with token v2 format",
                                enforcementPoint);
                        return opaInput.copyAndTranslatePrincipalToTokenV2Structure()
                                .toSingle()
                                .flatMap(opaInputCopy -> evaluatePolicy(enforcementPoint, opaInputCopy, true));
                    }
                }
            }
            return Single.just(opaResponse);
        }
    }
}
