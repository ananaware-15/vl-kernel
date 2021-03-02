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
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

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

    public Single<Boolean> verify(DnpOpaInput opaInputJson, String... policyNames) {
        return internalVerifier.verify(opaInputJson, policyNames);
    }

    private Single<Boolean> doVerify(DnpOpaInput opaInputJson, String... policyNames) {
        if (Objects.nonNull(opaInputJson) && ArrayUtils.isNotEmpty(policyNames)) {
            String opaInput = opaInputJson.toJson().toString();
            return Observable.fromIterable(List.of(policyNames))
                    .flatMap(policyName -> verifySinglePolicy(policyName, opaInput).toObservable())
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
        Single<Boolean> verify(DnpOpaInput opaInputJson, String... policyNames);
    }

    //this class is to allow the base apps(owned by Prometheus) to operate by default without policies
    //until Authz builds the policies bundles for them an their opa containers downloads them.
    private class StartupVerifier implements InternalVerifier {

        private PolicyVerifier parent;

        private StartupVerifier(PolicyVerifier policyVerifier) {
            this.parent = policyVerifier;
        }

        @Override
        public Single<Boolean> verify(DnpOpaInput opaInputJson, String... policyNames) {
            if (opaInputJson.hasPrometheusAsOwner()) {
                return opaClient.getDataForPath("localId")
                        .flatMap(policies -> {
                            if (!policies.isEmpty() && !policies.getJsonObject("result").isEmpty()) {
                                //opa now has policies so switching parent internal verifier to the default verifier
                                logger.info("Switching to default policy verifier");
                                parent.internalVerifier = parent::doVerify;
                                return parent.doVerify(opaInputJson, policyNames);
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
            return parent.doVerify(opaInputJson, policyNames);
        }
    }

    private static class TLOpaClient {
        private static final int OPA_CLIENT_PORT = 8181;
        private static final String OPA_CLIENT_HOST = "localhost";
        private static final String VERSION_PREFIX = "/v1";
        private static final String DATA_OPERATION = "/data";
        private static final List<String> RESERVED_REGO_KEYWORDS = List.of("as", "default", "else", "false", "import",
                "package", "not", "null", "true", "with", "some");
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
            AtomicReference<String> resultRef = new AtomicReference<>(
                    dataPath.replace(':', '.')
                            .replace('-', '.'));

            //this will append "_" at the end of each reserved rego keyword found in the policyName
            RESERVED_REGO_KEYWORDS.forEach(keyWord -> resultRef.set(resultRef.get()
                    .replaceAll("(\\.*" + keyWord + ")", "$1_")
                    .replaceAll("(\\.*" + keyWord + ")\\.{1}", "$1_.")));
            return resultRef.get().replaceAll("\\.", "/");
        }
    }
}
