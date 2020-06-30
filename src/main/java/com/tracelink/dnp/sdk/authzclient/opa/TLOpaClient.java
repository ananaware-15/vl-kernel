package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;

public class TLOpaClient {

    private static volatile boolean initialized = false;
    private WebClient httpClient;
    private Integer portNumber;
    private static final String VERSION_PREFIX = "/v1";
    private static final String POLICY_OPERATION = "/policies";
    private static final String DATA_OPERATION = "/data";
    private static final TLOpaClient INSTANCE = new TLOpaClient();

    private TLOpaClient() {

    }

    /**
     * Initial a loading cache for TLDBclients
     * @param vertx         - vertx
     */
    public synchronized void init(Vertx vertx) {
        if (!initialized) {
            httpClient = WebClient.create(vertx);
            portNumber = OpaConfigurationConstants.OPA_CLIENT_PORT;
            initialized = true;
        }
    }

    public static TLOpaClient getInstance() {
        return INSTANCE;
    }

    /**
     * Get certain policy by package name from OPA engine
     *
     * @param policyPackageName
     *            certain policy package name
     *
     * @param policyContent
     *            policy content
     *
     * @return policy content
     *
     */
    public Single<JsonObject> createUpdatePolicy(String policyPackageName, String policyContent) {
        return Try.of(() -> httpClient
                .put(portNumber, OpaConfigurationConstants.BASE_URL,
                        VERSION_PREFIX + POLICY_OPERATION + "/" + policyPackageName)
                .as(BodyCodec.jsonObject())
                .rxSendBuffer(Buffer.buffer("package " + policyPackageName + "\n" + policyContent))
                .map(HttpResponse::body))
                .getOrElseGet(Single::error);
    }

    /**
     * Get certain policy by package name from OPA engine
     *
     * @param policyPackageName
     *            certain policy package name
     *
     * @return policy content
     *
     */
    public Single<JsonObject> deletePolicy(String policyPackageName) {
        return Try.of(() -> httpClient
                .delete(portNumber, OpaConfigurationConstants.BASE_URL,
                        VERSION_PREFIX + POLICY_OPERATION + "/" + policyPackageName)
                .as(BodyCodec.jsonObject())
                .rxSend()
                .map(HttpResponse::body))
                .getOrElseGet(Single::error);
    }

    /**
     * Get a document that requires input.
     *
     * @param dataPath
     *            path of requested document
     * @param input
     *            input (must be in json format)
     *
     * @return calculated document
     *
     */
    public Single<String> getDataWithInput(String dataPath, String input) {
        return Try.of(() -> httpClient
                .post(portNumber, OpaConfigurationConstants.BASE_URL,
                        VERSION_PREFIX + DATA_OPERATION + "/"
                                + dataPath.replaceAll("\\.", "/"))
                .as(BodyCodec.string())
                .rxSendBuffer(Buffer.buffer(input))
                .map(HttpResponse::body))
                .getOrElseGet(Single::error);
    }

    private boolean checkOkSuccess(HttpResponse<JsonObject> response) {
        return response.getDelegate().statusCode() == OpaConfigurationConstants.HttpResponseCode.OK.getCode();
    }

    private boolean checkNoContentSuccess(HttpResponse<JsonObject> response) {
        return response.getDelegate().statusCode() == OpaConfigurationConstants.HttpResponseCode.NO_CONTENT.getCode();
    }

    /**
     *
     * @return json object of all policies
     */
    public Single<JsonObject> getAllPolicies() {
        return Try.of(() -> httpClient
                .get(portNumber, OpaConfigurationConstants.BASE_URL, VERSION_PREFIX + POLICY_OPERATION)
                .as(BodyCodec.jsonObject())
                .rxSend()
                .map(HttpResponse::body))
                .getOrElseGet(Single::error);
    }
}