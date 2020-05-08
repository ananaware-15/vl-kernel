package com.tracelink.dnp.sdk.healthcheck;

import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.circuitbreaker.CircuitBreaker;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.net.InetAddress;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

public abstract class HealthCheck<T> {
    private static final long DEFAULT_FREQUENCY = 5000L;
    protected final String name;
    protected final Vertx vertx;
    private final AtomicInteger failsCounter;
    private final Long millisecondsFrequency;
    private Long taskId;
    private CircuitBreaker circuitBreaker;

    /**
     * @param configs the configurations for this HealthCheck.
     */
    public HealthCheck(HealthCheckConfigs<?> configs) {
        if (StringUtils.isEmpty(configs.name)) {
            throw new IllegalArgumentException("name cannot be null");
        }
        if (Objects.isNull(configs.vertx)) {
            throw new IllegalArgumentException("vertx cannot be null");
        }
        this.name = configs.name;
        this.vertx = configs.vertx;
        String appName = ApplicationContext.get().map(ModuleContext::getAppName).orElse("");
        String hostName = Try.of(InetAddress::getLocalHost).map(InetAddress::getHostName).orElse("");
        this.failsCounter = DefaultMetricRegistry.instance()
                .gauge(this.getClass(),
                        "health_check." + configs.name + ".failures",
                        new AtomicInteger(),
                        AtomicInteger::doubleValue,
                        Pair.of("appName", appName),
                        Pair.of("hostName", hostName));
        this.millisecondsFrequency = ObjectUtils.defaultIfNull(configs.millisecondsFrequency, DEFAULT_FREQUENCY);
        this.circuitBreaker = Objects.isNull(configs.circuitBreakerOptions)
                              ? null
                              : CircuitBreaker.create("circuit_breaker." + name, vertx, configs.circuitBreakerOptions);
    }

    /**
     * @return true if the HealthCheck is healthy. False otherwise.
     */
    public boolean isHealthy() {
        return this.failsCounter.get() == 0;
    }

    /**
     * Starts this HealthCheck
     */
    public synchronized void start() {
        if (Objects.isNull(this.taskId)) {
            var executingHandler = Objects.nonNull(this.circuitBreaker)
                                   ? createCheckHandlerWithCircuitBreaker(getCheckCommand())
                                   : createCheckHandler(getCheckCommand());

            this.taskId = vertx.setPeriodic(millisecondsFrequency, executingHandler);
        }
    }

    /**
     * Stops this HealthCheck
     */
    public synchronized void stop() {
        if (Objects.nonNull(this.taskId)) {
            vertx.cancelTimer(taskId);
            this.taskId = null;
            if (Objects.nonNull(this.circuitBreaker)) {
                this.circuitBreaker.reset();
            }
        }
    }

    protected abstract Handler<Promise<T>> getCheckCommand();

    private Handler<Long> createCheckHandler(Handler<Promise<T>> checkCommand) {
        return timerId -> {
            Promise<T> promiseResult = Promise.promise();
            setPromiseResultHandler(promiseResult);
            Try.run(() -> checkCommand.handle(promiseResult)).onFailure(promiseResult::tryFail);
        };
    }

    private Handler<Long> createCheckHandlerWithCircuitBreaker(Handler<Promise<T>> checkCommand) {
        return timerId -> {
            Promise<T> promiseResult = Promise.promise();
            //here the promisedResult and circuitBreakerPromise is the same object
            circuitBreaker.executeAndReport(promiseResult, circuitBreakerPromise ->
                    Try.run(() -> setPromiseResultHandler(circuitBreakerPromise))
                            .andThen(() -> checkCommand.handle(circuitBreakerPromise))
                            .onFailure(circuitBreakerPromise::tryFail)
            );
        };
    }

    private void setPromiseResultHandler(Promise<T> promisedResult) {
        promisedResult.future().setHandler(event -> {
            if (promisedResult.future().failed()) {
                failsCounter.incrementAndGet();
            } else {
                //resetting the counter on success
                failsCounter.set(0);
            }
        });
    }

    @Override
    public String toString() {
        return name + " is " + (isHealthy() ? "Healthy" : "UnHealthy");
    }

    public static class HealthCheckConfigs<C extends HealthCheckConfigs<C>> {
        private String name;
        private Vertx vertx;
        private CircuitBreakerOptions circuitBreakerOptions;
        private Long millisecondsFrequency;

        public String getName() {
            return name;
        }

        public C withName(String name) {
            this.name = name;
            return self();
        }

        public Vertx getVertx() {
            return vertx;
        }

        public C withVertx(Vertx vertx) {
            this.vertx = vertx;
            return self();
        }

        public CircuitBreakerOptions getCircuitBreakerOptions() {
            return circuitBreakerOptions;
        }

        public C withCircuitBreakerOptions(CircuitBreakerOptions circuitBreakerOptions) {
            this.circuitBreakerOptions = circuitBreakerOptions;
            return self();
        }

        public Long getMillisecondsFrequency() {
            return millisecondsFrequency;
        }

        public C withMillisecondsFrequency(Long millisecondsFrequency) {
            this.millisecondsFrequency = millisecondsFrequency;
            return self();
        }

        private C self() {
            return (C) this;
        }
    }
}
