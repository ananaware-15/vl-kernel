package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.circuitbreaker.CircuitBreaker;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.net.InetAddress;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public abstract class HealthCheck<T> {
    private static final long DEFAULT_FREQUENCY = 5000L;
    protected final String name;
    protected final Vertx vertx;
    private final AtomicInteger failsCounter;
    private final AtomicReference<String> failureReason = new AtomicReference<>();
    private final Long millisecondsFrequency;
    private Long taskId;
    private CircuitBreaker circuitBreaker;
    protected Integer id;
    protected final String manifestId;
    protected final String appversionId;
    protected final String appName;
    protected final String applicationId;
    protected final String moduleName;
    protected final String moduleType;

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
        this.id = ObjectUtils.defaultIfNull(configs.id, configs.name.hashCode());
        this.vertx = configs.vertx;
        String appName = ApplicationContext.getAppName().orElse("");
        String hostName = Try.of(InetAddress::getLocalHost).map(InetAddress::getHostName).orElse("");
        this.failsCounter = DefaultMetricRegistry.instance()
                .gauge(this.getClass(), configs.getName() + ".failures",
                        new AtomicInteger(),
                        AtomicInteger::doubleValue,
                        Pair.of("appName", appName),
                        Pair.of("hostName", hostName));
        this.millisecondsFrequency = ObjectUtils.defaultIfNull(configs.millisecondsFrequency, DEFAULT_FREQUENCY);
        this.circuitBreaker = Objects.isNull(configs.circuitBreakerOptions)
                              ? null
                              : CircuitBreaker.create("circuit_breaker." + name, vertx, configs.circuitBreakerOptions);

        this.manifestId = configs.manifestId;
        this.appversionId = configs.appversionId;
        this.appName = configs.appName;
        this.applicationId = configs.applicationId;
        this.moduleName = configs.moduleName;
        this.moduleType = configs.moduleType;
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
     * @return Json Object containing the health check status information.
     */
    public JsonObject getHealthCheckStatus() {
        JsonObject healthStatus = new JsonObject();
        healthStatus.put("id", this.id);
        healthStatus.put("healthcheckName", this.name);
        healthStatus.put("isHealthy", this.isHealthy());
        healthStatus.put("failureReason", this.getFailureReason());

        healthStatus.put("manifestId", this.manifestId);
        healthStatus.put("appversionId", this.appversionId);
        healthStatus.put("appName", this.appName);
        healthStatus.put("applicationId", this.applicationId);
        healthStatus.put("moduleName", this.moduleName);
        healthStatus.put("moduleType", this.moduleType);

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
        promisedResult.future().onComplete(event -> {
            if (event.failed()) {
                failsCounter.incrementAndGet();
                this.failureReason.set(event.cause().getLocalizedMessage());
            } else {
                //resetting the counter and failure reason on success
                failsCounter.set(0);
                this.failureReason.set(null);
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
        private Integer id;
        private String manifestId;
        private String appversionId;
        private String appName;
        private String applicationId;
        private String moduleName;
        private String moduleType;

        public String getName() {
            return name;
        }

        public C withName(String name) {
            this.name = name;
            return self();
        }

        public String getManifestId() {
            return manifestId;
        }

        public C withManifestId(String manifestId) {
            this.manifestId = manifestId;
            return self();
        }

        public String getAppversionId() {
            return appversionId;
        }

        public C withAppversionId(String appversionId) {
            this.appversionId = appversionId;
            return self();
        }

        public String getAppName() {
            return appName;
        }

        public C withAppName(String appName) {
            this.appName = appName;
            return self();
        }

        public String getApplicationId() {
            return applicationId;
        }

        public C withApplicationId(String applicationId) {
            this.applicationId = applicationId;
            return self();
        }

        public String getModuleName() {
            return moduleName;
        }

        public C withModuleName(String moduleName) {
            this.moduleName = moduleName;
            return self();
        }

        public String getModuleType() {
            return moduleType;
        }

        public C withModuleType(String moduleType) {
            this.moduleType = moduleType;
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

        public Integer getId() {
            return id;
        }

        public C withId(Integer id) {
            this.id = id;
            return self();
        }

        private C self() {
            return (C) this;
        }
    }
}
