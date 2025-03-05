package com.tracelink.dnp.sdk.authzclient.opa;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.exceptions.ConnectionNotAvailableException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.http.HttpMethod;
import io.vertx.ext.web.client.WebClientOptions;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class TLOpaClientImpl implements TLOpaClient {
    static final int MAX_RETRY_COUNT = 4;
    private static final int SEND_FAILURE_COUNT_FATAL = 30;
    private static final String EVALUATOR_DATA_PATH = "/v1/data/evaluator";
    private static final String VERSION_AND_POLICIES_PATH = "/v1/policies/";
    private final Vertx vertx;
    private final AtomicReference<WebClient> clientRef = new AtomicReference<>();
    private final AtomicInteger failureCount = new AtomicInteger();
    private String policiesPrefix;

    TLOpaClientImpl(Vertx vertx) {
        this.vertx = vertx;
        clientRef.set(createWebClient());
    }

    /**
     * @return a json object contained at the specified data path.
     */
    @Override
    public Single<Boolean> isOpaReady() {
        return getPolicy("evaluator.rego")
                .map(response -> response.containsKey("result"))
                .onErrorReturnItem(false);
    }

    /**
     * Get a document that requires input.
     *
     * @param input input (must be in json format)
     * @return calculated document
     */
    @Override
    public Single<JsonObject> queryEvaluatorWithInput(String input) {
        return send(HttpMethod.POST, EVALUATOR_DATA_PATH, input)
                .flatMap(this::extractBodyAsJson);
    }

    private Single<JsonObject> extractBodyAsJson(HttpResponse<String> response) {
        return Try.ofNullable(response.body())
                .flatMap(JsonObject::fromJson)
                .toSingle();
    }

    /**
     * @param policiesFullName the policy full name.
     * @return a json object containing the specified policy.
     */
    @Override
    public Single<Map<String, String>> getPoliciesRawContent(List<String> policiesFullName) {
        if (CollectionUtils.isEmpty(policiesFullName)) {
            return Single.just(Map.of());
        }
        return Observable.fromIterable(Sets.newHashSet(policiesFullName))
                .flatMapSingle(this::getPolicyRawContent)
                .toMap(Pair::getKey, Pair::getValue);
    }

    private Single<Pair<String, String>> getPolicyRawContent(String policyFullName) {
        return getPolicy(policyFullName)
                .filter(jsonPolicy -> jsonPolicy.containsKey("result"))
                .map(jsonPolicy -> jsonPolicy.getJsonObject("result"))
                .filter(jsonResult -> jsonResult.containsKey("raw"))
                .map(jsonResult -> Pair.of(policyFullName, jsonResult.getString("raw", StringUtils.EMPTY)))
                .onErrorReturn(throwable -> Pair.of(policyFullName, throwable.getMessage()))
                .toSingle(Pair.of(policyFullName, StringUtils.EMPTY));
    }

    private Single<JsonObject> getPolicy(String policyFullName) {
        return updatePoliciesPrefixIfNeeded()
                .flatMap(ign -> sendGet(buildFullOpaPolicyPath(policyFullName)))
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
                .flatMap(this::extractBodyAsJson);
    }

    String buildFullOpaPolicyPath(String partialDataPath) {
        return VERSION_AND_POLICIES_PATH + this.policiesPrefix + partialDataPath;
    }

    private Single<String> updatePoliciesPrefixIfNeeded() {
        if (StringUtils.isBlank(this.policiesPrefix)) {
            return sendGet("/v1/config")
                    .flatMap(this::extractBodyAsJson)
                    .map(response -> response.getJsonObject("result", new JsonObject()))
                    .flatMap(result -> {
                        if (result.containsKey("bundles")) {
                            //new opa server config for bundle
                            this.policiesPrefix = result.getJsonObject("bundles").fieldNames().stream()
                                    .map(service -> service + "/")
                                    .findFirst()
                                    .orElse(null);
                        } else {
                            //old opa server config for bundle
                            var bundleName = result.at("bundle.name", String.class);
                            if (StringUtils.isNotBlank(bundleName)) {
                                this.policiesPrefix = bundleName + "/";
                            }
                        }
                        return Single.just(StringUtils.defaultString(this.policiesPrefix));
                    });
        }
        return Single.just(this.policiesPrefix);
    }

    private Single<HttpResponse<String>> sendGet(String uri) {
        return send(HttpMethod.GET, uri, null);
    }

    //packaged scope for testing purposes
    Single<HttpResponse<String>> send(HttpMethod method, String uri, String requestBody) {
        ExponentialRetryRx retryRx = ExponentialRetryRx.builder()
                .withExponentialDelay(250, 1.5)
                .withMaximumRetryCount(MAX_RETRY_COUNT)
                .build();

        return Single.fromCallable(clientRef::get)
                .flatMap(client -> client.request(method, uri)
                        .as(BodyCodec.string())
                        .rxSendBuffer(Buffer.buffer(StringUtils.defaultString(requestBody)))
                        .observeOn(Schedulers.io()))
                .doOnError(ex -> onSendFailure())
                .retryWhen(retryRx)
                .onErrorResumeNext(ex ->
                        Single.error(new ConnectionNotAvailableException("Failed to connect to OPA server: "
                                + ex.getMessage())))
                .doOnSuccess(ign -> failureCount.set(0))
                .flatMap(response -> {
                    int code = response.statusCode();
                    if (code >= 500) {
                        String message = String.format("Invalid response from OPA server [%d] : [%s] : [%s]",
                                code, response.statusMessage(), response.body());
                        return Single.error(new InternalServerErrorException(message));
                    }
                    return Single.just(response);
                });
    }

    private void onSendFailure() {
        int count = failureCount.incrementAndGet();
        if (count >= SEND_FAILURE_COUNT_FATAL) {
            // Something is horribly wrong
            LivenessManager.getInstance().setAliveStatusFalse("Unable to connect to OPA server");
        }

        WebClient oldClient = clientRef.getAndSet(createWebClient());
        Try.run(oldClient::close);
    }

    private WebClient createWebClient() {
        return WebClient.create(vertx, new WebClientOptions().setDefaultPort(8181));
    }
}
