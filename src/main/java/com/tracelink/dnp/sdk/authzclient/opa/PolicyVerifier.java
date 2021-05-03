package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.RegExUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class PolicyVerifier {
    private static final String OPA_RESPONSE_KEY = "result";
    private static PolicyVerifier INSTANCE;
    private final ContextLogger logger;
    private final TLOpaClient opaClient;
    private InternalVerifier internalVerifier;
    private static boolean initialized = false;

    /**
     * @param opa    the opa client
     * @param logger the logger
     */
    private PolicyVerifier(TLOpaClient opa, ContextLogger logger) {
        this.logger = logger;
        opaClient = opa;
        this.internalVerifier = new StartupVerifier(this);
    }

    /**
     * @param vertx  the vertex
     * @param logger the logger
     */
    public static synchronized void init(Vertx vertx, ContextLogger logger) {
        if (!initialized) {
            INSTANCE = new PolicyVerifier(new TLOpaClient(vertx), logger);
            initialized = true;
        }
    }

    public static PolicyVerifier getInstance() {
        return INSTANCE;
    }

    public Single<Boolean> verify(DnpOpaInput opaInputJson, String solutionId, String... policyNames) {
        return internalVerifier.verify(opaInputJson, solutionId, Arrays.asList(policyNames.clone()));
    }

    private Single<List<String>> validateAndNormalizeWithSolutionId(String solutionId, List<String> policyNames) {
        if (StringUtils.isEmpty(solutionId)) {
            logger.error("Detected attempt to verify a policy for an app that does not have a solution id");
            return Single.error(new IllegalArgumentException("Solution id cannot be null"));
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

    private Single<Boolean> doVerify(DnpOpaInput opaInputJson, String solutionId, List<String> policyNames) {
        if (Objects.nonNull(opaInputJson)) {
            return validateAndNormalizeWithSolutionId(solutionId, policyNames)
                    .flatMapObservable(Observable::fromIterable)
                    .flatMap(policyName -> verifySinglePolicy(policyName, opaInputJson.toJson().toString())
                            .toObservable())
                    .reduce(true, (bool1, bool2) -> bool1 && bool2);
        }
        return Single.just(false);
    }

    private Single<Boolean> verifySinglePolicy(String policyPackageName, String data) {
        logger.debug("verifySinglePolicy: policy input payload data {}", data);
        return opaClient.queryDataWithInput(policyPackageName + ".allow", data)
                .map(response -> {
                    if (response.isEmpty()) {
                        logger.debug("Policy not found, deny by default");
                        return false;
                    } else {
                        //result will be in the format of: {"result":true}
                        logger.debug("Policy verification result of {} {}", policyPackageName, response);
                        return response.getBoolean(OPA_RESPONSE_KEY, false);
                    }
                });
    }

    private interface InternalVerifier {
        Single<Boolean> verify(DnpOpaInput opaInputJson, String solutionId, List<String> policyNames);
    }

    //this class is to allow the base apps(owned by Prometheus) to operate by default without policies
    //until Authz builds the policies bundles for them an their opa containers downloads them.
    private class StartupVerifier implements InternalVerifier {

        private final PolicyVerifier parent;

        private StartupVerifier(PolicyVerifier policyVerifier) {
            this.parent = policyVerifier;
        }

        @Override
        public Single<Boolean> verify(DnpOpaInput opaInputJson, String solutionId, List<String> policyNames) {
            if (opaInputJson.hasPrometheusAsOwner()) {
                if (StringUtils.isEmpty(solutionId)) {
                    logger.warn("The app doesn't have a solution id yet");
                    return Single.just(true);
                }
                return opaClient.getDataForPath(solutionId)
                        .flatMap(policies -> {
                            if (!policies.isEmpty() && !policies.getJsonObject("result").isEmpty()) {
                                //opa now has policies so switching parent internal verifier to the default verifier
                                logger.info("Startup verifier found policies. Switching to default policy verifier");
                                parent.internalVerifier = parent::doVerify;
                                return parent.doVerify(opaInputJson, solutionId, policyNames);
                            } else {
                                logger.warn("There are still no policies in OPA");
                                return Single.just(true);
                            }
                        })
                        .doOnError(error -> logger.error("Startup verifier failed ", error));
            }
            //the operating app is not owned by Prometheus therefore
            //switching parent internal verifier to the default verifier
            logger.info("Switching to default policy verifier");
            parent.internalVerifier = parent::doVerify;
            return parent.doVerify(opaInputJson, solutionId, policyNames);
        }
    }

    private static class TLOpaClient {
        private static final int OPA_CLIENT_PORT = 8181;
        private static final String OPA_CLIENT_HOST = "localhost";
        private static final String VERSION_PREFIX = "/v1";
        private static final String DATA_OPERATION = "/data";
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
                    .flatMap(request -> request.rxSendBuffer(Buffer.buffer(input)))
                    .map(HttpResponse::body)
                    .map(JsonObject::new);
        }

        /**
         * @param dataPath the data path.
         * @return a json object contained at the specified data path.
         */
        public Single<JsonObject> getDataForPath(String dataPath) {
            return Single.fromCallable(() -> httpClient
                    .get(OPA_CLIENT_PORT, OPA_CLIENT_HOST, buildFullOpaDataPath(dataPath))
                    .as(BodyCodec.string()))
                    .flatMap(request -> request.rxSendBuffer(Buffer.buffer(StringUtils.EMPTY)))
                    .map(HttpResponse::body)
                    .map(JsonObject::new);
        }

        private String buildFullOpaDataPath(String partialDataPath) {
            return VERSION_PREFIX + DATA_OPERATION + "/" + normalizeDataPath(partialDataPath);
        }

        static String normalizeDataPath(String dataPath) {
            return normalizePolicyPackageNameForRego(dataPath).replaceAll("\\.", "/");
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
