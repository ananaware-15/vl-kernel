package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleHealthCheckConfig;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Scheduler;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;

import java.util.Optional;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static java.lang.System.currentTimeMillis;

public class ModuleHealthCheck {

    private final String name;
    private final TLToggleCircuitBreaker breaker;
    private final ModuleHealthCheckConfig config;
    private final ContextLogger logger;
    private Scheduler.Worker worker;
    private Disposable healthCheckPeriodic;
    private Phaser healthCheckPhaser;

    /**
     * Construct the ModuleHealthCheck.
     *
     * @param moduleContext - Module context
     * @param registry      - Circuit Breaker registry
     * @param logger        - Context logger
     */
    public ModuleHealthCheck(ModuleContext moduleContext,
                             ModuleCircuitBreakerRegistry registry,
                             ContextLogger logger) {

        this.name = String.join(".",
                moduleContext.getAppName(),
                moduleContext.getModuleName(),
                moduleContext.getBuildName(),
                "moduleHealthCheck");

        this.breaker = registry.getCustomCircuitBreaker(name, TLCircuitBreakerType.MODULE_HEALTH,
                TLToggleCircuitBreaker.class, true);
        this.config = moduleContext.getModuleHealthcheck();
        this.logger = logger;

        // Initialize to closed state
        this.breaker.onSuccess(0, TimeUnit.MILLISECONDS);
    }

    /**
     * Get the health check name.
     *
     * @return Name
     */
    public String getName() {
        return name;
    }

    /**
     * Start the health check.
     *
     * @param contextCreator - Callback to create the TL Context
     * @param moduleHolder   - App module holder
     */
    public void start(Supplier<Maybe<TLContext>> contextCreator, TLApplicationModuleHolder moduleHolder) {
        // Open breaker until callback is executed for the first time
        breaker.onError(0, TimeUnit.MILLISECONDS, new InternalServerErrorException("Initializing open"));

        // Start periodic worker
        healthCheckPhaser = new Phaser(1);
        worker = Schedulers.io().createWorker();
        healthCheckPeriodic = worker.schedulePeriodically(() -> run(contextCreator, moduleHolder),
                0, config.getMilliSecondFrequency(), TimeUnit.MILLISECONDS);
    }

    /**
     * Stop the health check.
     */
    public void stop() {
        // Dispose of the periodic and worker to prevent new work from being scheduled
        Optional.ofNullable(healthCheckPeriodic).ifPresent(Disposable::dispose);
        Optional.ofNullable(worker).ifPresent(Scheduler.Worker::dispose);

        // Wait for any running health checks to complete
        Optional.ofNullable(healthCheckPhaser).ifPresent(Phaser::arriveAndAwaitAdvance);

        // Clear
        healthCheckPeriodic = null;
        worker = null;
        healthCheckPhaser = null;
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    private void run(Supplier<Maybe<TLContext>> contextCreator, TLApplicationModuleHolder moduleHolder) {
        Try.run(() -> {
            long start = currentTimeMillis();
            healthCheckPhaser.register();
            contextCreator.get()
                    .flatMapCompletable(moduleHolder::onHealthCheck)
                    .timeout(config.getTimeout(), TimeUnit.MILLISECONDS)
                    .doOnComplete(() -> breaker.onSuccess(currentTimeMillis() - start, TimeUnit.MILLISECONDS))
                    .doOnError(ex -> logger.error("Module health check failed [" + name + "]", ex))
                    .doOnError(ex -> breaker.onError(currentTimeMillis() - start, TimeUnit.MILLISECONDS, ex))
                    .onErrorComplete()
                    .doFinally(healthCheckPhaser::arrive)
                    .blockingAwait(config.getTimeout(), TimeUnit.MILLISECONDS);
        }).onFailure(ex -> logger.error("Failed to run module health check [" + name + "]", ex));
    }
}
