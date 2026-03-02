package com.tracelink.dnp.sdk.context.transport.rx;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.HttpResponse;
import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.companyobjectmanager.queryhttpwhitelistresponsev1.CompanyObjectManagerQueryHttpWhitelistResponseV1;
import com.tracelink.dnp.pojos.companyobjectmanager.queryhttpwhitelistv1.CompanyObjectManagerQueryHttpWhitelistV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.HttpResponseEntityImpl;
import com.tracelink.dnp.sdk.context.transport.HttpResponseImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.http.impl.headers.HeadersMultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientResponse;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class HttpsClientRxImpl implements HttpsClientRx {

    private final ModuleContext moduleContext;
    private final ContextLogger logger;
    private final DefaultMetricRegistry metricRegistry;
    private final Vertx vertx;
    private DnpContextRx context;

    protected static final int HTTPS_STANDARD_PORT = 443;
    static final int WHITELIST_EXPIRY = (int) TimeUnit.HOURS.toSeconds(1);
    static final String WHITELIST_KEY = "__internal/__http_whitelist-";
    private static final String HTTPS_TIMER = "https";
    private static final String HTTPS_SUCCESS_COUNTER = "httpsSuccessCount";
    private static final String HTTPS_FAILURE_COUNTER = "httpsFailureCount";
    private static final String CONTENT_LENGTH_KEY = "Content-Length";
    private static final String CONTENT_TYPE_KEY = "Content-Type";
    private static final String WHITELIST_CONFIG_EXPIRY = "httpWhitelistExpiry";
    private static final String WL_APP = "company-object-manager";
    private static final String WL_QUERY = WL_APP + ":query-httpWhitelist:v1";

    /**
     * Construct a HttpsClientRxImpl.
     *
     * @param moduleContext - module context
     * @param logger        - context logger
     * @param vertx         - Vert.x instance
     */
    public HttpsClientRxImpl(ModuleContext moduleContext,
                             ContextLogger logger,
                             Vertx vertx) {
        this.moduleContext = moduleContext;
        this.logger = logger;
        this.vertx = vertx;
        this.metricRegistry = DefaultMetricRegistry.instance(moduleContext);
    }

    /**
     * Copy-construct a HttpsClientRxImpl.
     *
     * @param httpsClientRx - existing HTTPS Client
     * @param logger        - context logger
     */
    public HttpsClientRxImpl(HttpsClientRx httpsClientRx, ContextLogger logger) {
        HttpsClientRxImpl httpsClientRxImpl = (HttpsClientRxImpl) httpsClientRx;
        this.moduleContext = httpsClientRxImpl.moduleContext;
        this.logger = logger;
        this.vertx = httpsClientRxImpl.vertx;
        this.metricRegistry = DefaultMetricRegistry.instance(moduleContext);
    }

    /**
     * Initialize the HTTPS Client.
     *
     * @param context - DnpContextRx instance
     */
    public void initialize(DnpContextRx context) {
        this.context = context;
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
        return post(host, path, data, new HashMap<>());
    }

    /**
     * Submit an HTTPS request using the POST method and custom headers.
     *
     * @param host    - host/domain
     * @param path    - URL path
     * @param data    - request data
     * @param headers - custom HTTP headers
     * @return HTTPS response
     */
    public Single<HttpResponse> post(String host, String path, JsonObject data, Map<String, Object> headers) {
        logRequest(host, path, data, headers);

        return getWhitelist()
                .flatMap(whitelist -> validateRequestHostAgainstWhitelist(whitelist, host).toSingle())
                .map(valid -> {
                    RequestOptions requestOptions = new RequestOptions()
                            .setSsl(true)
                            .setHost(host)
                            .setPort(HTTPS_STANDARD_PORT)
                            .setURI(path)
                            .setMethod(HttpMethod.POST);

                    if (MapUtils.isNotEmpty(headers)) {
                        requestOptions.setHeaders(convertHeadersMapIntoVertxMultiMap(headers));
                    }
                    return requestOptions;
                })
                .flatMap(requestOptions -> {
                    Timer.Sample sample = Timer.start();
                    Timer timer = metricRegistry.timer(this.getClass(), HTTPS_TIMER);

                    HttpClient vertxHttpClient = vertx.createHttpClient();
                    return vertxHttpClient.rxRequest(requestOptions)
                            .flatMap(req -> req.rxSend(data.toString()))
                            .doOnSuccess(this::logResponse)
                            .flatMap(this::convertVertxResponseToTlResponse)
                            .doFinally(() -> {
                                vertxHttpClient.close();
                                sample.stop(timer);
                            });
                })
                .doOnSuccess(resp ->
                        metricRegistry.counter(HttpsClientRxImpl.class, HTTPS_SUCCESS_COUNTER).increment())
                .doOnError(ex -> {
                    logError(host, path, ex);
                    metricRegistry.counter(HttpsClientRxImpl.class, HTTPS_FAILURE_COUNTER).increment();
                });
    }

    private Single<List<String>> getWhitelist() {
        String key = WHITELIST_KEY + context.headers().event().contextualOwner();
        return context.worldview().memcached().get(key)
                // TODO Lower to debug
                .doOnSuccess(resp -> context.log().info(() -> "Retrieved whitelist from MemCached: " + resp))
                .flatMap(listJson -> Json.decodeValue(listJson, TypeReferences.LIST_STRING).toMaybe())
                .filter(CollectionUtils::isNotEmpty)
                .onErrorResumeNext(Maybe.empty())
                .switchIfEmpty(Maybe.defer(this::getAndCacheWhitelist))
                .toSingle();
    }

    private Maybe<List<String>> getAndCacheWhitelist() {
        return getWhitelistFromCOM()
                .flatMap(this::cacheWhitelist)
                .onErrorResumeNext(Maybe.defer(this::getWhitelistFromKernelConfig));
    }

    private Maybe<List<String>> getWhitelistFromCOM() {
        String contextualOwner = context.headers().event().contextualOwner();
        String queryJson = String.format(WHITELIST_QUERY_FORMAT, contextualOwner);

        // TODO Lower to debug
        context.log().info(() -> String.format("Query COM for whitelist [%s] : %s", contextualOwner, queryJson));
        return Json.decodeValue(queryJson, CompanyObjectManagerQueryHttpWhitelistV1.class)
                .toSingle()
                .flatMap(query -> context.transport().events().send(
                        WL_QUERY, WL_APP, query, CompanyObjectManagerQueryHttpWhitelistResponseV1.class))
                // TODO Lower to debug
                .doOnSuccess(resp -> context.log().info(() -> "COM whitelist response: " + resp))
                .map(CompanyObjectManagerQueryHttpWhitelistResponseV1::getDocuments)
                .filter(CollectionUtils::isNotEmpty)
                .map(docs -> {
                    if (docs.size() > 1) {
                        String msg = String.format(
                                "Received multiple HTTP whitelists from %s for [%s]", WL_APP, contextualOwner);
                        throw new BadRequestException(msg);
                    }
                    var whitelist = docs.get(0).getPayload().getData().getHttpWhitelist();
                    context.log().info("Retrieved whitelist for [{}]: {}", contextualOwner, whitelist);
                    return whitelist;
                })
                .filter(CollectionUtils::isNotEmpty)
                .doOnError(ex -> context.log().error("Failed to retrieve whitelist for [" + contextualOwner + "]", ex))
                .switchIfEmpty(Maybe.<List<String>>error(new BadRequestException("No custom whitelist")));
    }

    private Maybe<List<String>> cacheWhitelist(List<String> whitelist) {
        int expiry = context.configuration().getValue(WHITELIST_CONFIG_EXPIRY, WHITELIST_EXPIRY, Integer.class);
        context.log().info(() -> String.format("Caching whitelist for %d seconds %s", expiry, whitelist));
        String key = WHITELIST_KEY + context.headers().event().contextualOwner();
        var memcached = context.worldview().memcached();
        return Json.encode(whitelist).toMaybe()
                .flatMap(listJson -> memcached.set(key, expiry, listJson)
                        .doOnError(ex -> context.log().warn("Failed to cache whitelist: " + listJson, ex))
                        .onErrorResumeNext(ex -> Single.just(false))
                        .toMaybe())
                .map(ign -> whitelist);
    }

    private Maybe<List<String>> getWhitelistFromKernelConfig() {
        return Maybe.fromCallable(() -> {
            KernelConfigurationSettingsTypeDefinition kernelConfig = moduleContext.getKernelConfiguration();
            return kernelConfig == null || kernelConfig.getHttpWhitelist() == null
                    ? Lists.<String>newArrayList()
                    : kernelConfig.getHttpWhitelist();
        }).doOnSuccess(list -> context.log().info(() -> "Using whitelist from Kernel config: " + list));
    }

    /**
     * Ensure that the host (domain) in the request is present in the configured whitelist.
     */
    private Try<Boolean> validateRequestHostAgainstWhitelist(List<String> whitelist, String host) {
        if (whitelist.contains(host)) {
            logger.debug(() -> String.format(
                    "Successfully validated host %s against whitelist %s", host, whitelist));
            return Try.success(true);
        } else {
            String errorText = "Failed to validate host " + host;
            String expandedErrorText = errorText + " against whitelist " + whitelist;
            logger.debug(expandedErrorText);
            return Try.failure(new ForbiddenException(errorText));
        }
    }

    private Single<HttpResponse> convertVertxResponseToTlResponse(HttpClientResponse vertxResponse) {
        Single<Buffer> bufferSingle = vertxResponse.rxBody();
        Single<HttpResponse> response = bufferSingle
                .map(Buffer::toString)
                .map(buffer -> new HttpResponseEntityImpl()
                        .withContentLength(Try.of(() -> Integer.parseInt(vertxResponse.getHeader(CONTENT_LENGTH_KEY)))
                                .orElse(0))
                        .withContentType(vertxResponse.getHeader(CONTENT_TYPE_KEY))
                        .withRawContent(buffer)
                        .withJsonContent(JsonObject.fromJson(buffer).orElse((JsonObject) null)))
                .map(entity -> new HttpResponseImpl()
                        .withStatusCode(vertxResponse.statusCode())
                        .withHeaders(convertVertxMultiMapIntoMap(vertxResponse.headers()))
                        .withReasonPhrase(vertxResponse.statusMessage())
                        .withEntity(entity));
        return response.doOnError(ex ->
                logger.error("Failed to convert Vert.x response to TL response", ex));
    }

    private MultiMap convertHeadersMapIntoVertxMultiMap(Map<String, Object> headers) {
        return Try.of(() -> headers.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> (String) entry.getValue())))
                .recoverWith(ex -> {
                    logger.warn("Failed to cast headers map values into strings", ex);
                    return Try.success(new HashMap<>());
                })
                .map(headersStringMap -> {
                    MultiMap multiMap = new HeadersMultiMap();
                    multiMap.addAll(headersStringMap);
                    return multiMap;
                })
                .getOrElseGet(ex -> {
                    logger.error("Failed to create Vert.x MultiMap", ex);
                    return new HeadersMultiMap();
                });
    }

    private Map<String, Object> convertVertxMultiMapIntoMap(io.vertx.reactivex.core.MultiMap headers) {
        return headers.entries()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (headerValue1, headerValue2) -> {
                    logger.warn(String.format("Found duplicate header values [%s/%s], will concatenate them",
                            headerValue1, headerValue2));
                    return headerValue1 + "," + headerValue2;
                }));
    }

    private void logRequest(String host, String path, JsonObject data, Map<String, Object> customHeaders) {
        Try.run(() -> {
            logger.info(String.format("Sending HTTPS request @ %s%s [%s]", host, path, data.toString()));
            if (customHeaders != null) {
                Map<String, String> stringMap = customHeaders.entrySet().stream()
                        .collect(Collectors.toMap(Map.Entry::getKey, entry -> (String) entry.getValue()));
                HashMap<String, String> stringHashMap = (HashMap<String, String>) stringMap;
                logger.info("Custom headers provided: " + stringHashMap);
            } else {
                logger.debug("Header override not provided.");
            }
        }).onFailure(ex -> logger.error("Failed to format debug log request", ex));
    }

    private void logResponse(HttpClientResponse response) {
        logger.debug("Received HTTPS response: " + response.toString());
    }

    private void logError(String host, String path, Throwable ex) {
        logger.error(String.format("Failed to send HTTPS request @ %s%s", host, path), ex);
    }

    private static final String WHITELIST_QUERY_FORMAT = ("{"
            + "  \"predicates\": ["
            + "    {"
            + "      \"type\": \"PREDICATE\","
            + "      \"logicalOperator\": \"TRUE\","
            + "      \"clauses\": ["
            + "        {"
            + "          \"type\": \"TERM\","
            + "          \"comparisonOperator\": \"EQ\","
            + "          \"schemaId\": \"company-object-manager:httpWhitelist\","
            + "          \"attributeName\": \"indexContextualOwnerId\","
            + "          \"constants\": ["
            + "            \"%s\""
            + "          ]"
            + "        }"
            + "      ]"
            + "    }"
            + "  ],"
            + "  \"maximumResults\": 2,"
            + "  \"pagingInfo\": \"\","
            + "  \"keyFormat\": \"PRIMARY_KEY\""
            + "}").replaceAll("\\s", "");
}
