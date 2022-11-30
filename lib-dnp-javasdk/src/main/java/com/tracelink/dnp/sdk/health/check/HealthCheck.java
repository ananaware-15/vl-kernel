package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.circuitbreaker.CircuitBreaker;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.AsyncResult;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.net.InetAddress;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public abstract class HealthCheck<T> {
    private static final long DEFAULT_FREQUENCY = 5000L;
    protected final String name;
    protected final Vertx vertx;
    protected final ContextLogger logger;
    private final AtomicInteger failsCounter;
    private final AtomicReference<String> failureReason = new AtomicReference<>();
    private final Long millisecondsFrequency;
    private final CircuitBreaker circuitBreaker;
    private final int failsLoggingPeriod;
    private final Integer livenessNotificationFailCount;
    private Long taskId;
    protected Integer id;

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
        if (Objects.isNull(configs.logger)) {
            throw new IllegalArgumentException("logger cannot be null");
        }
        if (configs.failsLoggingPeriod < 1) {
            throw new IllegalArgumentException("failsLoggingPeriod must be greater than 0");
        }
        this.name = configs.name;
        this.id = ObjectUtils.defaultIfNull(configs.id, configs.name.hashCode());
        this.vertx = configs.vertx;
        this.logger = configs.logger;
        this.failsLoggingPeriod = configs.getFailsLoggingPeriod();
        this.livenessNotificationFailCount = configs.getLivenessNotificationFailCount();

        String appName = ApplicationContext.getAppName().orElse("");
        String hostName = Try.of(InetAddress::getLocalHost).map(InetAddress::getHostName).orElse("");
        ModuleContext moduleContext =
                Optional.ofNullable(configs.moduleContext).orElse(ModuleContext.builder().build());

        this.failsCounter = DefaultMetricRegistry.instance(moduleContext)
                .gauge(this.getClass(), configs.getName() + ".failures",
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
     * @return the failure reason if the HealthCheck is not healthy. null otherwise.
     */
    public String getFailureReason() {
        return failureReason.get();
    }

    /**
     * Gets the health check status.
     *
     * @return Json Object containing the health check status information.
     */
    public JsonObject getHealthCheckStatus() {
        JsonObject healthStatus = new JsonObject();
        healthStatus.put("id", this.id);
        healthStatus.put("healthCheckName", this.name);
        healthStatus.put("isHealthy", this.isHealthy());
        healthStatus.put("failureReason", this.getFailureReason());

        return healthStatus;
    }

    /**
     * Starts this HealthCheck
     */
    public synchronized void start() {
        if (Objects.isNull(this.taskId)) {
            var executingHandler = Objects.nonNull(this.circuitBreaker)
                                   ? createCheckHandlerWithCircuitBreaker(getCheckCommand())
                                   : createCheckHandler(getCheckCommand());

            logger.info("Health check [{}] starting, frequency [{}] ms", name, millisecondsFrequency);
            this.taskId = vertx.setPeriodic(millisecondsFrequency, id -> performCheck(id, executingHandler));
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

    private void performCheck(long tid, Handler<Long> executingHandler) {
        Single.just(tid)
                .doOnSuccess(executingHandler::handle)
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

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
        promisedResult.future().onComplete(event -> {
            if (event.failed()) {
                doOnFailure(event);
            } else {
                //resetting the counter and failure reason on success
                failsCounter.set(0);
                this.failureReason.set(null);
            }
        });
    }

    private void doOnFailure(AsyncResult<T> result) {
        failsCounter.incrementAndGet();
        this.failureReason.set(result.cause().getLocalizedMessage());
        if (this.failsCounter.get() % this.failsLoggingPeriod == 0) {
            logger.warn("{} failed. Failures count {}, last failure reason {}",
                    this.name, this.failsCounter.get(), this.failureReason);
        }
        if (Objects.nonNull(this.livenessNotificationFailCount)
                && this.failsCounter.get() >= this.livenessNotificationFailCount) {
            if (LivenessManager.getInstance().getLivenessStatus().getIsAlive()) {
                logger.warn("{} has reached the critical number of failures {} to notify the Liveness Manager. "
                                + "The last failure reason was: '{}'. The app will restart shortly",
                        this.name, this.failsCounter.get(), this.failureReason);
                LivenessManager.getInstance().setAliveStatusFalse(this.failureReason.get());
            }
        }
    }

    @Override
    public String toString() {
        return name + " is " + (isHealthy() ? "Healthy" : "UnHealthy");
    }

    public static class HealthCheckConfigs<C extends HealthCheckConfigs<C>> {
        private String name;
        private Vertx vertx;
        private ContextLogger logger;
        private ModuleContext moduleContext;
        private CircuitBreakerOptions circuitBreakerOptions;
        private Long millisecondsFrequency;
        private Integer id;
        private int failsLoggingPeriod = 1;
        private Integer livenessNotificationFailCount;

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

        public ContextLogger getLogger() {
            return logger;
        }

        public C withLogger(ContextLogger logger) {
            this.logger = logger;
            return self();
        }

        public ModuleContext getModuleContext() {
            return moduleContext;
        }

        public C withModuleContext(ModuleContext moduleContext) {
            this.moduleContext = moduleContext;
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

        public Integer getId() {
            return id;
        }

        public C withId(Integer id) {
            this.id = id;
            return self();
        }

        public int getFailsLoggingPeriod() {
            return failsLoggingPeriod;
        }

        public C withFailsLoggingPeriod(int failsLoggingPeriod) {
            this.failsLoggingPeriod = failsLoggingPeriod;
            return self();
        }

        public Integer getLivenessNotificationFailCount() {
            return livenessNotificationFailCount;
        }

        public C withLivenessNotificationFailCount(Integer livenessNotificationFailCount) {
            this.livenessNotificationFailCount = livenessNotificationFailCount;
            return self();
        }

        private C self() {
            return (C) this;
        }
    }
}
