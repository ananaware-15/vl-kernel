package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TLOpaClient {

    private Logger logger = LoggerFactory.getLogger(TLOpaClient.class);
    private WebClient httpClient;
    private Integer portNumber;
    private static final String BASE_URL = "localhost";
    private static final String VERSION_PREFIX = "/v1";
    private static final String POLICY_OPERATION = "/policies";
    private static final String DATA_OPERATION = "/data";
    private static final Integer OK = 200;
    private static final Integer NO_CONTENT = 204;
    public static final String EMPTY_OPA_RESPONSE = "{}";

    /**
     * OPA engine client constructor
     *
     * @param portNumber
     *            The port number of the OPA engine running with app
     * @param vert
     *           The vertx that need by opa client to create web client
     *
     */
    public TLOpaClient(Integer portNumber, Vertx vert) {
        this.httpClient = WebClient.create(vert);
        this.portNumber = portNumber;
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
                .put(portNumber, BASE_URL, VERSION_PREFIX + POLICY_OPERATION + "/" + policyPackageName)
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
                .delete(portNumber, BASE_URL, VERSION_PREFIX + POLICY_OPERATION + "/" + policyPackageName)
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
                .post(portNumber, BASE_URL, VERSION_PREFIX + DATA_OPERATION + "/"
                        + dataPath.replaceAll("\\.", "/"))
                .as(BodyCodec.string())
                .rxSendBuffer(Buffer.buffer(input))
                .map(HttpResponse::body))
                .getOrElseGet(Single::error);
    }

    private boolean checkOkSuccess(HttpResponse<JsonObject> response) {
        return response.getDelegate().statusCode() == OK;
    }

    private boolean checkNoContentSuccess(HttpResponse<JsonObject> response) {
        return response.getDelegate().statusCode() == NO_CONTENT;
    }
}