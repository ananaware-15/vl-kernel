package com.tracelink.dnp.sdk.authzclient.opa;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpRequest;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.RegExUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class PolicyVerifier {
    private static final String OPA_RESPONSE_KEY = "result";
    private static final String SOLUTION_ID_OPA_VERIFY = "solutionIdOpaVerify";
    private static final String SOLUTION_ID_OPA_EVALUATE = "solutionIdOpaEvaluate";
    private static final String NULL_SOLUTION_ID_ERROR = "Solution id cannot be null";
    private static final String NULL_SOLUTION_ID_ALLOW =
            "The app doesn't have a Solution ID yet, but permitting request.";
    private static final String SUFFIX = ".handler.ep";
    private final TLOpaClient opaClient;
    private InternalVerifier internalVerifier;

    /**
     * @param vertx vertx Instance
     */
    public PolicyVerifier(Vertx vertx) {
        opaClient = new TLOpaClient(vertx);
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
        //TODO removed this for loop in 2022.3 or any 2022.2 patch release
        for (String policyName : policyNames) {
            policyNamesList.add(policyName + SUFFIX);
        }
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
        protected final List<JsonObject> bootstrapAllowResult = List.of(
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
                    .doOnSuccess(policiesContents -> opaInput.getLogger().warn(
                            "OPA policy verification denied for solutionId [{}] and policies {}."
                                    + " OpaInput: {} \nOpaResponses: {} \nPoliciesContents: {} ",
                            solutionId, policyNames,
                            opaInput.toJson().encodePrettily().orElse(StringUtils.EMPTY),
                            opaResponses, policiesContents))
                    .ignoreElement();
        }

        abstract Single<List<JsonObject>> evaluate(DnpOpaInput opaInputJson,
                                                   String solutionId, List<String> policyNames);
    }

    //this class is to allow the base apps(owned by Prometheus) to operate by default without policies
    //until Authz builds the policies bundles for them an their opa containers downloads them.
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
                    return Single.just(bootstrapAllowResult);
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
                                return Single.just(bootstrapAllowResult);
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
            if (Objects.nonNull(opaInput)) {
                if (StringUtils.isEmpty(solutionId)
                        && (opaInput.userBelongsToPrometheusCompany() || opaInput.userHasSpecialPermission())) {
                    opaInput.getLogger().warn(NULL_SOLUTION_ID_ALLOW);
                    return Single.just(bootstrapAllowResult);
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
            } else if (CollectionUtils.isEmpty(policyNames)) {
                return Single.error(new IllegalArgumentException("No policies specified for verification"));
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

    public static class TLOpaClient {
        private static final int OPA_CLIENT_PORT = 8181;
        private static final String OPA_CLIENT_HOST = "localhost";
        private static final String VERSION_PREFIX = "/v1";
        private static final String DATA_OPERATION = "/data";
        private static final String POLICY_OPERATION = "/policies";
        private static final List<String> RESERVED_REGO_KEYWORDS = List.of("as", "default", "else", "false", "import",
                "package", "not", "null", "true", "with", "some");
        private static final String UNSUPPORTED_REGO_SYMBOLS_REGEX =
                "([*@$&#~!?,\\\\%+^`';/=<>\\\"\\[\\]\\{\\}\\(\\)]+)";
        private final WebClient httpClient;

        private TLOpaClient(Vertx vertx) {
            httpClient = WebClient.create(vertx);
        }

        /**
         * Get a document that requires input.
         *
         * @param dataPath path of requested document
         * @param input    input (must be in json format)
         * @return calculated document
         */
        public Single<JsonObject> queryDataWithInput(String dataPath, String input) {
            return Single.fromCallable(() -> httpClient
                            .post(OPA_CLIENT_PORT, OPA_CLIENT_HOST, buildFullOpaDataPath(dataPath))
                            .as(BodyCodec.string()))
                    .flatMap(request -> this.send(request, input));
        }

        /**
         * @param dataPath the data path.
         * @return a json object contained at the specified data path.
         */
        public Single<JsonObject> getDataForPath(String dataPath) {
            return Single.fromCallable(() -> httpClient
                            .get(OPA_CLIENT_PORT, OPA_CLIENT_HOST, buildFullOpaDataPath(dataPath))
                            .as(BodyCodec.string()))
                    .flatMap(request -> this.send(request, StringUtils.EMPTY));
        }

        Single<JsonObject> send(HttpRequest<String> request, String opaInput) {
            return request.rxSendBuffer(Buffer.buffer(opaInput))
                    .map(HttpResponse::body)
                    .map(JsonObject::fromJson)
                    .flatMap(Try::toSingle);
        }

        private String buildFullOpaDataPath(String partialDataPath) {
            return VERSION_PREFIX + DATA_OPERATION + "/" + normalizeDataPath(partialDataPath);
        }

        static String normalizeDataPath(String dataPath) {
            return normalizePolicyPackageNameForRego(dataPath).replaceAll("\\.", "/");
        }

        /**
         * @param policiesFullName the policy full name.
         * @return a json object containing the specified policy.
         */
        public Single<List<String>> getPoliciesRawContent(List<String> policiesFullName) {
            return Observable.fromIterable(policiesFullName)
                    .flatMapSingle(this::getPolicyRawContent)
                    .toList();
        }

        /**
         * @param policyFullName the policy full name.
         * @return a json object containing the specified policy.
         */
        public Single<String> getPolicyRawContent(String policyFullName) {
            return getPolicy(policyFullName)
                    .filter(jsonPolicy -> jsonPolicy.containsKey("result"))
                    .map(jsonPolicy -> jsonPolicy.getJsonObject("result"))
                    .filter(jsonResult -> jsonResult.containsKey("raw"))
                    .map(jsonResult -> jsonResult.getString("raw", StringUtils.EMPTY))
                    .onErrorReturn(Throwable::getMessage)
                    .toSingle(StringUtils.EMPTY);
        }

        /**
         * @param policyFullName the policy full name.
         * @return a json object containing the specified policy.
         */
        public Single<JsonObject> getPolicy(String policyFullName) {
            return Single.fromCallable(() -> httpClient
                            .get(OPA_CLIENT_PORT, OPA_CLIENT_HOST, buildFullOpaPolicyPath(policyFullName))
                            .as(BodyCodec.string()))
                    .flatMap(request -> request.rxSendBuffer(Buffer.buffer(StringUtils.EMPTY)))
                    .flatMap(response -> {
                        if (response.statusCode() > 300) {
                            if (response.statusCode() == 404) {
                                return Single.error(new NoSuchElementException("Policy "
                                        + buildFullOpaPolicyPath(policyFullName) + " does not exist in OPA"));
                            }
                            return Single.error(new RuntimeException("Policy "
                                    + buildFullOpaPolicyPath(policyFullName) + " could not be retrieved from OPA."
                                    + "OpaResponseStatusCode: " + response.statusCode()
                                    + ", body:" + response.body()));
                        }
                        return Single.just(response);
                    })
                    .map(HttpResponse::body)
                    .map(JsonObject::fromJson)
                    .flatMap(Try::toSingle);
        }

        private String buildFullOpaPolicyPath(String partialDataPath) {
            return VERSION_PREFIX + POLICY_OPERATION + "/"
                    + normalizePolicyPackageNameForRego(partialDataPath) + ".rego";
        }

        //this method implementation has to match exactly as the one in Authz when it builds the policies packages
        static String normalizePolicyPackageNameForRego(String policyName) {
            AtomicReference<String> resultRef = new AtomicReference<>(
                    policyName.replace(':', '.')
                            .replace('-', '.'));

            //this will append "_" at the end of each reserved rego keyword found in the policyName
            RESERVED_REGO_KEYWORDS.forEach(keyWord -> resultRef.set(resultRef.get()
                    .replaceAll("(\\.*" + keyWord + ")", "$1_")
                    .replaceAll("(\\.*" + keyWord + ")\\.{1}", "$1_.")));

            //this will prefix any non supported rego symbols group with "_" + the hashCode of the group.
            //example "play:***.hand.$$.ler.ep" will be "play._41706.hand._1152.ler.ep"
            Pattern pattern = Pattern.compile(UNSUPPORTED_REGO_SYMBOLS_REGEX);
            resultRef.set(pattern.matcher(resultRef.get())
                    .replaceAll(matchResult -> "_" + matchResult.group().hashCode()));

            //this will prefix any substring that starts with "." + digit with an "_" to be "._digit"
            //example "a73b640b.9278.11eb.bb74" will be "a73b640b._9278._11eb.bb74"
            resultRef.set(resultRef.get()
                    .replaceAll("(\\.\\d)", "null$1")
                    .replace("null.", "._"));

            //this will prefix a string that starts with a digit with an "_" to be "_digit"
            //example "873b640b._9278._11eb._bb74" will be "_873b640b._9278._11eb.bb74"
            resultRef.set(RegExUtils.replaceFirst(resultRef.get(), "(^\\d)", "_$1"));

            return resultRef.get();
        }
    }
}
