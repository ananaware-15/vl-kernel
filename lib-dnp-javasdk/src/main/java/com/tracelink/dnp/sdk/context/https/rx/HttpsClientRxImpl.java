package com.tracelink.dnp.sdk.context.https.rx;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.https.rx.HttpResponse;
import com.tracelink.dnp.api.context.https.rx.HttpsClientRx;
import com.tracelink.dnp.sdk.context.https.HttpResponseImpl;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.http.impl.headers.HeadersMultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientResponse;

import java.util.Map;

public class HttpsClientRxImpl implements HttpsClientRx {

    private HttpClient vertxHttpClient;
    private boolean initialized;

    private static final int PORT = 8080; // TODO FIX

    public HttpsClientRxImpl() {
    }

    /**
     * Initialize the HTTPS Client.
     *
     * @return Completable when the client is initialized
     */
    public Completable initialize() {
        return Completable.fromAction(() -> {
            Vertx vertx = VertxUtils.getInstance().getVertx().orElse(Vertx.vertx());
            vertxHttpClient = vertx.createHttpClient();
        }).doOnComplete(() -> initialized = true).doOnError(ex -> {
            System.out.println("Failed to initialize HTTP Client: " + ex.getMessage());
        });
    }

    /**
     * Submit an HTTPS request using the POST method.
     *
     * @param host - host/domain
     * @param path - URL path
     * @param data - request data
     * @return HTTPS response
     */
    public Single<HttpResponse> post(String host, String path, JsonObject data) {
        return vertxHttpClient.rxRequest(HttpMethod.POST, PORT, host, path)
                .flatMap(req -> req.rxSend(data.toString()))
                .map(this::convertVertxResponseToTlResponse);
    }

    /**
     * Submit an HTTPS request using the POST method using custom headers.
     *
     * @param host    - host/domain
     * @param path    - URL path
     * @param data    - request data
     * @param headers - custom HTTP headers
     * @return HTTPS response
     */
    public Single<HttpResponse> post(String host, String path, JsonObject data, Map<String, Object> headers) {
        RequestOptions requestOptions = new RequestOptions();
        requestOptions.setHost(host);
        requestOptions.setURI(path);
        requestOptions.setHeaders(convertHeadersIntoVertxMultiMap(headers));
        return vertxHttpClient.rxRequest(requestOptions)
                .flatMap(req -> req.rxSend(data.toString()))
                .map(this::convertVertxResponseToTlResponse);
    }

    private HttpResponse convertVertxResponseToTlResponse(HttpClientResponse vertxResponse) {
        return new HttpResponseImpl();
    }

    private MultiMap convertHeadersIntoVertxMultiMap(Map<String, Object> headers) {
        return new HeadersMultiMap();
    }
}
