package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.http.RequestOptions;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;

abstract class HttpCircuitBreaker extends TLCircuitBreaker {

    protected HttpCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);
    }

    /**
     * When created the circuit breaker is initialized to the OPEN state.  It is to remain OPEN until the
     * server is verified operational, which is done by calling the server health check endpoint.  Once
     * it is up and running the circuit breaker can be CLOSED, and start behaving normally.
     */
    protected void initCircuitBreaker(String name, RequestOptions requestOptions) {
        // Force breaker to the OPEN state
        getLogger().info("Initializing {} circuit breaker to OPEN state", name);
        this.circuitBreaker.transitionToForcedOpenState();

        // Periodic check to see if TLDB container is up and healthy
        Vertx vertx = VertxUtils.getInstance().getVertx().orElse(Vertx.vertx());
        HttpClient httpClient = vertx.createHttpClient();

        ExponentialRetryRx retry = ExponentialRetryRx.builder()
                .withExponentialDelay(500, 2.0)
                .withMaximumDelayInMilliseconds(60000)
                .build();

        httpClient.rxRequest(requestOptions)
                .flatMap(HttpClientRequest::rxSend)
                .map(resp -> {
                    int code = resp.statusCode();
                    if (code >= 300) {
                        resp.end();

                        throw new ServiceTemporaryUnavailableException(
                                "Invalid response from " + name + " server, statusCode [" + code + "]");
                    }
                    return resp;
                })
                .doOnSuccess(resp -> {
                    // Server is up and running, transition circuit breaker to closed state
                    getLogger().info("{} server operational, closing circuit breaker", name);
                    this.circuitBreaker.transitionToClosedState();
                    resp.end();
                    httpClient.close();
                })
                .doOnError(ex -> {
                    // TLDB not yet operational
                    getLogger().warn(name + " circuit breaker failed to connect with server", ex);
                })
                .retryWhen(retry)
                .subscribeOn(Schedulers.io())
                .subscribe();
    }
}
