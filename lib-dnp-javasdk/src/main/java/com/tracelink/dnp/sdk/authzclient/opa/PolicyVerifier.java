package com.tracelink.dnp.sdk.authzclient.opa;

import com.google.common.base.Splitter;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang.math.NumberUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

public class PolicyVerifier {
    private static final String OPA_RESPONSE_KEY = "result";
    private static final String SOLUTION_ID_OPA_VERIFY = "solutionIdOpaVerify";
    private static final String SOLUTION_ID_OPA_EVALUATE = "solutionIdOpaEvaluate";
    private static final String NULL_SOLUTION_ID_ERROR = "Solution id cannot be null";
    private static final String NULL_SOLUTION_ID_ALLOW =
            "The app doesn't have a Solution ID yet, but permitting request.";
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
     * @param opaInput    the opa input
     * @param solutionId  the solution id
     * @param policyNames the policies names that have to be verified
     * @return a boolean representing if the verification resulted in allow or denied action
     */
    public Single<Boolean> verify(DnpOpaInput opaInput, String solutionId, String... policyNames) {
        var policyNamesList = Lists.newArrayList(policyNames);
        opaInput.getLogger().addContextParam(SOLUTION_ID_OPA_VERIFY, solutionId);
        return internalVerifier.verify(opaInput, solutionId, policyNamesList)
                .doOnEvent((res, ex) -> opaInput.getLogger().removeContextParam(SOLUTION_ID_OPA_VERIFY));
    }

    /**
     * @param opaInput   the opa input
     * @param solutionId the solution id
     * @param policyName he policy name that has to be evaluated
     * @return a JsonObject representing the opa evaluation result
     */
    public Single<JsonObject> evaluate(DnpOpaInput opaInput, String solutionId, String policyName) {
        opaInput.getLogger().addContextParam(SOLUTION_ID_OPA_EVALUATE, solutionId);
        return evaluateMany(opaInput, solutionId, policyName)
                .map(evaluateResults -> evaluateResults.stream().findFirst().orElse(new JsonObject()))
                .doOnEvent((res, ex) -> opaInput.getLogger().removeContextParam(SOLUTION_ID_OPA_EVALUATE));
    }

    private Single<List<JsonObject>> evaluateMany(DnpOpaInput opaInputJson, String solutionId, String... policyNames) {
        return internalVerifier.evaluate(opaInputJson, solutionId, Arrays.asList(policyNames.clone()));
    }

    private abstract static class InternalVerifier {
        static final String ALLOW_KEY = "allow";
        static final String TOKEN_VERSION = "token_version";
        protected final List<JsonObject> defaultAllowResult = List.of(
                new JsonObject().put(OPA_RESPONSE_KEY, new JsonObject().put(ALLOW_KEY, true)));
        protected final PolicyVerifier parent;

        protected InternalVerifier(PolicyVerifier parent) {
            this.parent = parent;
        }

        Single<Boolean> verify(DnpOpaInput opaInput, String solutionId, List<String> policyNames) {
            return this.evaluate(opaInput, solutionId, policyNames)
                    .flatMap(opaResults -> {
                                boolean isAllowed = CollectionUtils.isNotEmpty(opaResults)
                                        && opaResults.stream()
                                        .map(opaResult -> opaResult.getJsonObject(OPA_RESPONSE_KEY))
                                        .map(result -> Objects.nonNull(result)
                                                && !result.isEmpty()
                                                && result.getBoolean(ALLOW_KEY, false))
                                        .reduce(false, (bool1, bool2) -> bool1 || bool2);
                                if (!isAllowed) {
                                    return logPolicyVerifyDenied(opaInput, solutionId, policyNames, opaResults)
                                            .toSingleDefault(isAllowed);
                                }
                                return Single.just(isAllowed);
                            }
                    );
        }

        private Completable logPolicyVerifyDenied(DnpOpaInput opaInput, String solutionId,
                                                  List<String> policyNames, List<JsonObject> opaResponses) {
            String solutionIdStart = solutionId + ".";
            var fullPolicyNames = policyNames.stream()
                    .map(policyName -> policyName.startsWith(solutionIdStart)
                            ? policyName
                            : solutionIdStart + policyName)
                    .collect(Collectors.toList());
            return parent.opaClient.getPoliciesRawContent(fullPolicyNames)
                    .doOnError(error -> opaInput.getLogger().error("Failed to get policies", error))
                    .onErrorReturnItem(new ArrayList<>())
                    .doOnSuccess(policiesContents -> PolicyVerifier.logPolicyVerifyDenied(opaInput, solutionId,
                            policyNames, opaResponses, policiesContents, 14000))
                    .doOnError(error -> opaInput.getLogger().error("Logging opa results failed", error))
                    .ignoreElement()
                    .onErrorComplete();
        }

        abstract Single<List<JsonObject>> evaluate(DnpOpaInput opaInputJson,
                                                   String solutionId, List<String> policyNames);
    }

    static void logPolicyVerifyDenied(DnpOpaInput opaInput, String solutionId,
                                      List<String> policyNames, List<JsonObject> opaResponses,
                                      List<String> policiesContents, int opaInputMaxLengthPerLog) {
        var opaInputString = opaInput.toJson().encodePrettily().orElse(StringUtils.EMPTY);
        if (opaInputString.length() < opaInputMaxLengthPerLog) {
            opaInput.getLogger().warn(
                    "OPA policy verification denied for solutionId [{}] and policies {}."
                            + " \nOpaInput: {} \nOpaResponses: {} \nPoliciesContents: {} ",
                    solutionId, policyNames, opaInputString, opaResponses, policiesContents);
        } else {
            var largeOpaInputId = DnpUtils.uuid();
            var opaInputParts = splitByNewLineAroundMaxLimit(opaInputString, opaInputMaxLengthPerLog);
            var opaPartsCount = opaInputParts.size();
            var opaInputMessage = String.format("The OpaInput is to large and is split into %d parts. "
                            + "Use the OpaInput id %s to find all its parts",
                    opaPartsCount, largeOpaInputId);
            opaInput.getLogger().warn(
                    "OPA policy verification denied for solutionId [{}] and policies {}."
                            + " \nOpaInput: {} \nOpaResponses: {} \nPoliciesContents: {} ",
                    solutionId, policyNames, opaInputMessage, opaResponses, policiesContents);

            for (int i = 0; i < opaPartsCount; i++) {
                opaInput.getLogger().warn("OpaInput part {} of {} for OpaInput id {} \n{}",
                        i + 1, opaPartsCount, largeOpaInputId, opaInputParts.get(i));
            }
        }
    }

    static List<String> splitByNewLineAroundMaxLimit(String parsingString, int maxLimit) {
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
        public Single<List<JsonObject>> evaluate(DnpOpaInput opaInput,
                                                 String solutionId, List<String> policyNames) {
            var logger = opaInput.getLogger();
            if (opaInput.isAppOwnedByPrometheus()
                    || opaInput.userBelongsToPrometheusCompany()
                    || opaInput.userHasSpecialPermission()) {
                if (StringUtils.isEmpty(solutionId)) {
                    logger.warn(NULL_SOLUTION_ID_ALLOW);
                    return Single.just(defaultAllowResult);
                }
                return opaClient.getDataForPath(solutionId)
                        .flatMap(policies -> {
                            if (Objects.nonNull(policies)
                                    && !policies.isEmpty()
                                    && !policies.getJsonObject(OPA_RESPONSE_KEY).isEmpty()) {
                                //opa now has policies so switching parent internal verifier to the default verifier
                                logger.info("Startup verifier found policies. Switching to default policy verifier");
                                parent.internalVerifier = new DefaultVerifier(this.parent);
                                return parent.internalVerifier.evaluate(opaInput, solutionId, policyNames);
                            } else {
                                logger.warn("There are still no policies in OPA for solution id : {}", solutionId);
                                return Single.just(defaultAllowResult);
                            }
                        })
                        .doOnError(error -> logger.error("Startup verifier failed ", error));
            }
            //the operating app is not owned by Prometheus therefore
            //switching parent internal verifier to the default verifier
            logger.info("Switching to default policy verifier");
            parent.internalVerifier = new DefaultVerifier(this.parent);
            return parent.internalVerifier.evaluate(opaInput, solutionId, policyNames);
        }
    }

    private class DefaultVerifier extends InternalVerifier {

        private DefaultVerifier(PolicyVerifier parent) {
            super(parent);
        }

        @Override
        public Single<List<JsonObject>> evaluate(DnpOpaInput opaInput,
                                                 String solutionId, List<String> policyNames) {
            if (CollectionUtils.isEmpty(policyNames)) {
                return Single.error(new IllegalArgumentException("No policies specified for evaluation"));
            }

            if (Objects.nonNull(opaInput)) {
                if (StringUtils.isEmpty(solutionId)
                        && (opaInput.userBelongsToPrometheusCompany() || opaInput.userHasSpecialPermission())) {
                    opaInput.getLogger().warn(NULL_SOLUTION_ID_ALLOW);
                    return Single.just(defaultAllowResult);
                }

                if (policyNames.size() == 1 && opaInput.isWorkflowCommonInvokedByThisApp(policyNames.get(0))) {
                    opaInput.getLogger().debug(() ->
                            String.format("Allowing %s workflow request", policyNames.get(0)));
                    return Single.just(defaultAllowResult);
                }

                if (policyNames.size() == 1 && opaInput.isMessageFlowCommonInvokedByThisApp(policyNames.get(0))) {
                    opaInput.getLogger().debug(() ->
                            String.format("Allowing %s MessageFlow request", policyNames.get(0)));
                    return Single.just(defaultAllowResult);
                }

                if (policyNames.size() == 1 && opaInput.isSystemDebugInvokedByEnvManager(policyNames.get(0))) {
                    opaInput.getLogger().debug(() ->
                            String.format("Allowing %s system-module-debug request", policyNames.get(0)));
                    return Single.just(defaultAllowResult);
                }

                return validateAndNormalizeWithSolutionId(opaInput.getLogger(), solutionId, policyNames)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(policyName -> evaluateSinglePolicy(policyName, opaInput))
                        .toList();
            }
            return Single.error(new IllegalArgumentException("Opa input cannot be null"));
        }

        private Single<List<String>> validateAndNormalizeWithSolutionId(ContextLogger logger,
                                                                        String solutionId,
                                                                        List<String> policyNames) {
            if (StringUtils.isEmpty(solutionId)) {
                logger.error("Detected attempt to evaluate a policy for an app that does not have a solution id");
                return Single.error(new IllegalArgumentException(NULL_SOLUTION_ID_ERROR));
            } else {
                String solutionIdStart = solutionId + ".";
                var res = policyNames.stream()
                        .map(policyName -> policyName.startsWith(solutionIdStart)
                                ? policyName
                                : solutionIdStart + policyName)
                        .collect(Collectors.toList());
                return Single.just(res);
            }
        }

        private Single<JsonObject> evaluateSinglePolicy(String policyPackageName, DnpOpaInput opaInput) {
            return evaluatePolicy(policyPackageName, opaInput, false);
        }

        private Single<JsonObject> evaluatePolicy(String policyPackageName, DnpOpaInput opaInput, boolean retried) {
            String opaInputString = opaInput.toJson().toString();
            var logger = opaInput.getLogger();
            logger.debug("Evaluating OPA policy {} with input: {}", policyPackageName, opaInputString);
            return opaClient.queryDataWithInput(policyPackageName, opaInputString)
                    .map(response -> {
                        if (Objects.isNull(response) || response.isEmpty()) {
                            logger.warn("Policy {} does not exist in OPA", policyPackageName);
                        } else {
                            //result will be in the format of: {"result":{"allow": true, ...}}
                            logger.debug("OPA policy {} evaluation result: {}", policyPackageName, response);
                        }
                        return response;
                    })
                    //TODO remove when all policies have been fixed to accommodate the new authz token v3 structure
                    .flatMap(response ->
                            retryEvaluateForOldPolicyIfNeeded(policyPackageName, opaInput, response, retried));
        }

        //TODO remove when all policies have been fixed to accommodate the new authz token v3 structure
        private Single<JsonObject> retryEvaluateForOldPolicyIfNeeded(String policyPackageName,
                                                                     DnpOpaInput opaInput,
                                                                     JsonObject opaResponse,
                                                                     boolean retried) {
            if (!retried && Objects.nonNull(opaResponse) && !opaResponse.isEmpty()) {
                var result = opaResponse.getJsonObject(OPA_RESPONSE_KEY);
                if (Objects.nonNull(result) && !result.getBoolean(ALLOW_KEY, false)) {
                    if (!result.containsKey(TOKEN_VERSION)) {
                        opaInput.getLogger().info("Policy {} expects the principal with token v2 format",
                                policyPackageName);
                        return opaInput.copyAndTranslatePrincipalToTokenV2Structure()
                                .toSingle()
                                .flatMap(opaInputCopy -> evaluatePolicy(policyPackageName, opaInputCopy, true));
                    }
                }
            }
            return Single.just(opaResponse);
        }
    }
}
