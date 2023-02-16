package com.tracelink.dnp.sdk.context.https.rx;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.https.HttpResponse;
import com.tracelink.dnp.api.context.https.rx.HttpsClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.https.HttpResponseEntityImpl;
import com.tracelink.dnp.sdk.context.https.HttpResponseImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.http.impl.headers.HeadersMultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientResponse;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

public class HttpsClientRxImpl implements HttpsClientRx {

    private HttpClient vertxHttpClient;
    private ModuleContext moduleContext;
    private ContextLogger logger;
    private boolean initialized;

    /**
     * Construct a HttpsClientRxImpl.
     *
     * @param moduleContext - module context
     * @param logger        - logger
     */
    public HttpsClientRxImpl(ModuleContext moduleContext, ContextLogger logger) {
        this.moduleContext = moduleContext;
        this.logger = logger;
    }

    /**
     * Initialize the HTTPS Client.
     *
     * @return Completable when the client is initialized
     */
    public Completable initialize() {
        Vertx vertx = VertxUtils.getInstance().getVertx().orElse(Vertx.vertx());
        return initialize(vertx.createHttpClient());
    }

    /**
     * Initialize the HTTPS Client with a Vert.X client.
     *
     * @param httpClient - Vert.x HttpClient
     * @return Completable when the client is initialized
     */
    public Completable initialize(HttpClient httpClient) {
        Completable initializer;
        if (httpClient != null) {
            initializer = Completable.fromAction(() -> vertxHttpClient = httpClient);
        } else {
            initializer = Completable.fromAction(() -> {
                Vertx vertx = VertxUtils.getInstance().getVertx().orElse(Vertx.vertx());
                vertxHttpClient = vertx.createHttpClient();
            });
        }
        return initializer.doOnComplete(() -> initialized = true).doOnError(ex ->
                System.out.println("Failed to initialize HTTP Client: " + ex.getMessage()));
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
        logRequest(host, path, data, null);

        Timer.Sample sample = Timer.start();
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        Timer timer = metricRegistry.timer(this.getClass(), "https");

        return vertxHttpClient.rxRequest(HttpMethod.POST, host, path)
                .flatMap(req -> req.rxSend(data.toString()))
                .doOnSuccess(this::logResponse)
                .flatMap(this::convertVertxResponseToTlResponse)
                .doOnError(ex -> logError(host, path, ex))
                .doFinally(() -> sample.stop(timer));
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
        logRequest(host, path, data, headers);

        RequestOptions requestOptions = new RequestOptions();
        requestOptions.setHost(host);
        requestOptions.setURI(path);
        requestOptions.setHeaders(convertHeadersMapIntoVertxMultiMap(headers));
        requestOptions.setMethod(HttpMethod.POST);

        Timer.Sample sample = Timer.start();
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        Timer timer = metricRegistry.timer(this.getClass(), "https");

        return vertxHttpClient.rxRequest(requestOptions)
                .flatMap(req -> req.rxSend(data.toString()))
                .doOnSuccess(this::logResponse)
                .flatMap(this::convertVertxResponseToTlResponse)
                .doOnError(ex -> logError(host, path, ex))
                .doFinally(() -> sample.stop(timer));
    }

    private Single<HttpResponse> convertVertxResponseToTlResponse(HttpClientResponse vertxResponse) {
        Single<Buffer> bufferSingle = vertxResponse.rxBody();
        Single<HttpResponse> response = bufferSingle
                .flatMap(buffer -> Try.of(buffer::toString).flatMap(bufferString -> {
                    if (StringUtils.isEmpty(bufferString)) {
                        logger.debug("Response body is empty.");
                        return Try.success(new JsonObject());
                    } else {
                        return JsonObject.fromJson(bufferString);
                    }
                }).toSingle())
                .map(json -> new HttpResponseEntityImpl()
                        .withContentLength(Integer.parseInt(vertxResponse.getHeader("Content-Length")))
                        .withContentType(vertxResponse.getHeader("Content-Type"))
                        .withRawContent(json.toString())
                        .withJsonContent(json))
                .map(entity -> new HttpResponseImpl()
                        .withStatusCode(vertxResponse.statusCode())
                        .withHeaders(convertVertxMultiMapIntoMap(vertxResponse.headers()))
                        .withReasonPhrase(vertxResponse.statusMessage())
                        .withEntity(entity));
        return response.doOnError(ex ->
                logger.error("Failed to convert Vert.x response to TL response", ex));
    }

    private MultiMap convertHeadersMapIntoVertxMultiMap(Map<String, Object> headers) { // TODO convert to return try
        Map<String, String> headersStringMap;
        try {
            headersStringMap = headers.entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, entry -> (String) entry.getValue()));
        } catch (Exception ex) {
            logger.warn("Failed to cast headers map values into strings", ex);
            headersStringMap = new HashMap<>();
        }
        MultiMap multiMap = new HeadersMultiMap();
        multiMap.addAll(headersStringMap);
        return multiMap;
    }

    private Map<String, Object> convertVertxMultiMapIntoMap(io.vertx.reactivex.core.MultiMap headers) {
        return headers.entries().stream().collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private void logRequest(String host, String path, JsonObject data, Map<String, Object> customHeaders) {
        Try.run(() -> {
            logger.debug(String.format("Sending HTTPS request @ %s/%s [%s]", host, path, data.toString()));
            if (customHeaders != null) {
                Map<String, String> stringMap = customHeaders.entrySet().stream()
                        .collect(Collectors.toMap(Map.Entry::getKey, entry -> (String) entry.getValue()));
                HashMap<String, String> stringHashMap = (HashMap<String, String>) stringMap;
                logger.debug("Custom headers provided: " + stringHashMap.toString());
            } else {
                logger.debug("Header override not provided.");
            }
        }).onFailure(ex -> logger.error("Failed to format debug log request", ex));
    }

    private void logResponse(HttpClientResponse response) {
        logger.debug("Received HTTPS response: " + response.toString());
    }

    private void logError(String host, String path, Throwable ex) {
        logger.error(String.format("Failed to send HTTPS request @ %s/%s", host, path), ex);
    }
}
