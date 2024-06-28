package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.ResourceCircuitBreakerMonitor;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import org.apache.commons.io.IOUtils;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

abstract class HttpCircuitBreaker extends TLCircuitBreaker {

    protected HttpCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);
    }

    /**
     * When created the circuit breaker is initialized to the OPEN state.  It is to remain OPEN until the
     * server is verified operational, which is done by calling the server health check endpoint.  Once
     * it is up and running the circuit breaker can be CLOSED, and start behaving normally.
     */
    protected void initCircuitBreaker(String name, RequestOptions healthCheckRequestOptions) {
        // Kick this off to a background thread so that the state transition events are seen
        Schedulers.io().scheduleDirect(() ->
                        performCircuitBreakerInit(name, healthCheckRequestOptions), 10, TimeUnit.MILLISECONDS);
    }

    private void performCircuitBreakerInit(String name, RequestOptions healthCheckRequestOptions) {
        // Force breaker to the OPEN state
        getLogger().info("Initializing {} circuit breaker to OPEN state", name);
        this.circuitBreaker.transitionToForcedOpenState();

        // Periodic check to see if TLDB container is up and healthy
        Vertx vertx = VertxUtils.getInstance().getVertx().orElse(Vertx.vertx());
        HttpClient httpClient = vertx.createHttpClient();
        ExponentialRetryRx retry = ResourceCircuitBreakerMonitor.retryBuilder().build();
        Timer.Sample startup = Timer.start();

        //noinspection ResultOfMethodCallIgnored
        httpClient.rxRequest(healthCheckRequestOptions)
                .flatMap(HttpClientRequest::rxSend)
                .flatMapCompletable(resp -> {
                    int code = resp.statusCode();
                    return resp.rxEnd().andThen(Completable.fromAction(() -> {
                        if (code >= 300) {
                            throw new ServiceTemporaryUnavailableException(
                                    "Invalid response from " + name + " server, statusCode [" + code + "]");
                        }
                    }));
                })
                .doOnComplete(() -> {
                    // Server is up and running, transition circuit breaker to closed state
                    getLogger().info("{} server operational, closing circuit breaker", name);
                    this.circuitBreaker.transitionToClosedState();
                    this.getMetrics().recordStartup(startup);
                })
                .doOnError(ex -> {
                    // Server not yet operational
                    getLogger().warn(name + " circuit breaker failed to connect with server", ex);
                })
                .retryWhen(retry)
                .subscribeOn(Schedulers.io())
                .subscribe(httpClient::close);
    }
}
