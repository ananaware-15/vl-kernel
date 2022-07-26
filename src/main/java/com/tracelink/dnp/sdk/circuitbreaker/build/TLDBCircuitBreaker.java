package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.http.RequestOptions;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;

public class TLDBCircuitBreaker extends TLCircuitBreaker {

    /**
     * Construct a TLCircuitBreaker.
     *
     * @param builder - Circuit breaker builder
     */
    private TLDBCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);

        // Initialize breaker
        initTldbCircuitBreaker();
    }

    /**
     * When created the TDLB circuit breaker is initialized to the OPEN state.  It is to remain OPEN until the
     * TLDB server is verified operational, which is done by calling the TDLB server health check endpoint.  Once
     * TLDB is up and running the circuit breaker can be CLOSED, and start behaving normally.
     */
    private void initTldbCircuitBreaker() {
        // Force breaker to the OPEN state
        getLogger().info("Initializing TLDB circuit breaker to OPEN state");
        this.circuitBreaker.transitionToForcedOpenState();

        // Periodic check to see if TLDB container is up and healthy
        Vertx vertx = VertxUtils.getInstance().getVertx().orElse(Vertx.vertx());
        HttpClient httpClient = vertx.createHttpClient();
        RequestOptions requestOptions = new RequestOptions()
                .setHost("localhost").setPort(8888).setURI("/health-check").setTimeout(2000L);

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

                        throw new TLDBServerBusyException(
                                "Invalid response from TLDB server, statusCode [" + code + "]");
                    }
                    return resp;
                })
                .doOnSuccess(resp -> {
                    // TLDB up and running, transition circuit breaker to half open and let it naturally close
                    getLogger().info("TLDB server operational, closing TLDB circuit breaker");
                    this.circuitBreaker.transitionToClosedState();
                    resp.end();
                    httpClient.close();
                })
                .doOnError(ex -> {
                    // TLDB not yet operational
                    getLogger().warn("TLDB circuit breaker failed to connect with TLDB server", ex);
                })
                .retryWhen(retry)
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    public static TLCircuitBreakerBuilder<?> builder() {
        return new TLDBCircuitBreakerBuilder();
    }

    public static class TLDBCircuitBreakerBuilder extends TLCircuitBreakerBuilder<TLDBCircuitBreakerBuilder> {

        TLDBCircuitBreakerBuilder() {
        }

        @Override
        public TLCircuitBreaker build() {
            return new TLDBCircuitBreaker(this);
        }
    }
}
