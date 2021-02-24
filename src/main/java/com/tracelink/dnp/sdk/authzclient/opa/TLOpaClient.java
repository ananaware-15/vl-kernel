package com.tracelink.dnp.sdk.authzclient.opa;

import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;
import org.apache.commons.lang3.StringUtils;

public class TLOpaClient {

    private boolean initialized = false;
    private WebClient httpClient;
    private Integer portNumber;
    private static final String VERSION_PREFIX = "/v1";
    private static final String DATA_OPERATION = "/data";
    private final Vertx vertx;

    public TLOpaClient(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Initial a loading cache for TLDBclient
     */
    public synchronized void init() {
        if (!initialized) {
            httpClient = WebClient.create(vertx);
            portNumber = OpaConfigurationConstants.OPA_CLIENT_PORT;
            initialized = true;
        }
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
                .post(portNumber, OpaConfigurationConstants.BASE_URL,
                        VERSION_PREFIX + DATA_OPERATION + "/"
                                + removeRegoWordFromDocumentDataPath(dataPath).replaceAll("\\.", "/"))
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
                .get(portNumber, OpaConfigurationConstants.BASE_URL,
                        VERSION_PREFIX + DATA_OPERATION + "/"
                                + removeRegoWordFromDocumentDataPath(dataPath).replaceAll("\\.", "/"))
                .as(BodyCodec.string()))
                .flatMap(request -> request.rxSendBuffer(Buffer.buffer(StringUtils.EMPTY)))
                .map(HttpResponse::body)
                .map(JsonObject::new);
    }

    static String removeRegoWordFromDocumentDataPath(String documentDataPath) {
        return StringUtils.endsWith(documentDataPath, ".rego.allow")
               ? StringUtils.removeEnd(documentDataPath, ".rego.allow") + ".allow"
               : documentDataPath;
    }
}