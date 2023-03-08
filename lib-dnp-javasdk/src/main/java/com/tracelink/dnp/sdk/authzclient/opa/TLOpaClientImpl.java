package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpRequest;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;
import org.apache.commons.lang3.RegExUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

public class TLOpaClientImpl implements TLOpaClient {
    private static final int OPA_CLIENT_PORT = 8181;
    private static final String OPA_CLIENT_HOST = "localhost";
    private static final String VERSION_AND_DATA_PATH = "/v1/data/";
    private static final String VERSION_AND_POLICIES_PATH = "/v1/policies/";
    private static final String TAR_GZ_EXT_PATH = ".tar.gz/";
    private static final List<String> RESERVED_REGO_KEYWORDS = List.of("as", "default", "else", "false", "import",
            "package", "not", "null", "true", "with", "some");
    private static final String UNSUPPORTED_REGO_SYMBOLS_REGEX =
            "([*@$&#~!?,\\\\%+^`';/=<>\\\"\\[\\]\\{\\}\\(\\)]+)";
    private final WebClient httpClient;

    TLOpaClientImpl(Vertx vertx) {
        httpClient = WebClient.create(vertx);
    }

    /**
     * Get a document that requires input.
     *
     * @param dataPath path of requested document
     * @param input    input (must be in json format)
     * @return calculated document
     */
    @Override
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
    @Override
    public Single<JsonObject> getDataForPath(String dataPath) {
        return Single.fromCallable(() -> httpClient
                        .get(OPA_CLIENT_PORT, OPA_CLIENT_HOST, buildFullOpaDataPath(dataPath))
                        .as(BodyCodec.string()))
                .flatMap(request -> this.send(request, StringUtils.EMPTY));
    }

    Single<JsonObject> send(HttpRequest<String> request, String opaInput) {
        return request.rxSendBuffer(Buffer.buffer(opaInput))
                .onErrorResumeNext(ex ->
                        Single.error(new InternalServerErrorException("Failed to connect to OPA server", ex)))
                .flatMap(this::extractBody)
                .map(JsonObject::fromJson)
                .flatMap(Try::toSingle);
    }

    private Single<String> extractBody(HttpResponse<String> response) {
        return Single.fromCallable(() -> {
            int code = response.statusCode();
            if (code >= 500) {
                String message = String.format("Invalid response from OPA server [%d] : [%s]",
                        code, response.statusMessage());
                throw new InternalServerErrorException(message);
            }
            return response.body();
        });
    }

    private String buildFullOpaDataPath(String partialDataPath) {
        return VERSION_AND_DATA_PATH + normalizeDataPath(partialDataPath);
    }

    static String normalizeDataPath(String dataPath) {
        return normalizePolicyPackageNameForRego(dataPath).replaceAll("\\.", "/");
    }

    /**
     * @param policiesFullName the policy full name.
     * @return a json object containing the specified policy.
     */
    @Override
    public Single<List<String>> getPoliciesRawContent(List<String> policiesFullName) {
        return Observable.fromIterable(policiesFullName)
                .flatMapSingle(this::getPolicyRawContent)
                .toList();
    }

    /**
     * @param policyFullName the policy full name.
     * @return a json object containing the specified policy.
     */
    @Override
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
    @Override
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

    static String buildFullOpaPolicyPath(String partialDataPath) {
        var policiesBundleName = EnvironmentUtils.getDeploymentName();
        if (StringUtils.isBlank(policiesBundleName)) {
            throw new IllegalStateException("Failed to compute policy bundle name "
                    + "because the deployment name could not be found");
        } else {
            policiesBundleName += TAR_GZ_EXT_PATH;
        }
        return VERSION_AND_POLICIES_PATH + policiesBundleName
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
