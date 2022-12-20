package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleHealthCheckConfig;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import io.reactivex.Maybe;
import io.reactivex.Scheduler;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;

import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static java.lang.System.currentTimeMillis;

public class ModuleHealthCheck {

    private final TLToggleCircuitBreaker breaker;
    private final ModuleHealthCheckConfig config;
    private final ContextLogger logger;
    private Scheduler.Worker worker;
    private Disposable healthCheckPeriodic;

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

        String name = moduleContext.getModuleName()
                + "_" + moduleContext.getBuildName()
                + "-" + moduleContext.moduleHash();

        this.breaker = registry.getCustomCircuitBreaker(name, TLToggleCircuitBreaker.class, true);
        this.config = moduleContext.getModuleHealthcheck();
        this.logger = logger;

        // Initialize to open state
        this.breaker.onError(0, TimeUnit.MILLISECONDS, new InternalServerErrorException("Initializing open"));
    }

    /**
     * Start the health check.
     *
     * @param contextCreator - Callback to create the TL Context
     * @param moduleHolder   - App module holder
     */
    public void startHealthCheck(Supplier<Maybe<TLContext>> contextCreator, TLApplicationModuleHolder moduleHolder) {
        worker = Schedulers.io().createWorker();
        healthCheckPeriodic = worker.schedulePeriodically(() -> run(contextCreator, moduleHolder),
                0, config.getMilliSecondFrequency(), TimeUnit.MILLISECONDS);
    }

    /**
     * Stop the health check.
     */
    public void stopHealthCheck() {
        Optional.ofNullable(healthCheckPeriodic).ifPresent(Disposable::dispose);
        Optional.ofNullable(worker).ifPresent(Scheduler.Worker::dispose);
    }

    private void run(Supplier<Maybe<TLContext>> contextCreator, TLApplicationModuleHolder moduleHolder) {
        long start = currentTimeMillis();
        contextCreator.get()
                .flatMapCompletable(moduleHolder::onHealthCheck)
                .timeout(config.getTimeout(), TimeUnit.MILLISECONDS)
                .doOnComplete(() -> breaker.onSuccess(currentTimeMillis() - start, TimeUnit.MILLISECONDS))
                .doOnError(ex -> logger.error("Module health check failed", ex))
                .doOnError(ex -> breaker.onError(currentTimeMillis() - start, TimeUnit.MILLISECONDS, ex))
                .subscribe();
    }
}
