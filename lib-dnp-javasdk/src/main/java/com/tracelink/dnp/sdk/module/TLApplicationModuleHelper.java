package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.check.ModuleHealthCheck;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import io.reactivex.Completable;
import io.reactivex.Maybe;

import java.util.function.Function;

public class TLApplicationModuleHelper {

    private final TLApplicationModuleHolder moduleHolder;
    private final ModuleHealthCheck moduleHealthCheck;
    private final ContextLogger logger;

    /**
     * Construct TLApplicationModule.
     *
     * @param moduleContext - Module context
     * @param registry      - Circuit breaker registry
     * @param moduleHolder  - App module holder
     * @param logger        - Context logger
     */
    public TLApplicationModuleHelper(ModuleContext moduleContext,
                                     ModuleCircuitBreakerRegistry registry,
                                     TLApplicationModuleHolder moduleHolder,
                                     ContextLogger logger) {
        this.moduleHolder = moduleHolder;
        this.moduleHealthCheck = new ModuleHealthCheck(moduleContext, registry, logger);
        this.logger = logger;
    }

    public TLApplicationModuleHolder holder() {
        return moduleHolder;
    }

    /**
     * Get the health check name.
     *
     * @return Name
     */
    public String getHealthCheckName() {
        return moduleHealthCheck.getName();
    }

    /**
     * Start the application module.
     *
     * @param contextCreator - Callback to create the TL Context
     * @return Completable
     */
    public Completable start(Function<String, Maybe<TLContext>> contextCreator) {
        return Completable.defer(() -> startModule(contextCreator))
                .andThen(Completable.defer(() -> startHealthCheck(contextCreator)));
    }

    /**
     * Stop the application module.
     *
     * @param contextCreator - Callback to create the TL Context
     * @return Completable
     */
    public Completable stop(Function<String, Maybe<TLContext>> contextCreator) {
        return Completable.defer(this::stopHealthCheck)
                .andThen(Completable.defer(() -> stopModule(contextCreator)));
    }

    @Override
    public String toString() {
        return moduleHolder.toString();
    }

    private Completable startModule(Function<String, Maybe<TLContext>> contextCreator) {
        return contextCreator.apply("start")
                .flatMapCompletable(moduleHolder::onStart)
                .doOnError(ex -> logger.error("Failed to start " + moduleHolder, ex));
    }

    private Completable startHealthCheck(Function<String, Maybe<TLContext>> contextCreator) {
        return Completable.fromAction(() -> moduleHealthCheck.start(contextCreator, moduleHolder))
                .doOnComplete(() -> logger.info("Successfully started health check for " + moduleHolder))
                .doOnError(ex -> logger.error("Failed to start health check for " + moduleHolder, ex));
    }

    private Completable stopHealthCheck() {
        return Completable.fromAction(moduleHealthCheck::stop);
    }

    private Completable stopModule(Function<String, Maybe<TLContext>> contextCreator) {
        return contextCreator.apply("finish")
                .flatMapCompletable(moduleHolder::onFinish)
                .doOnError(ex -> logger.error("Failed to stop " + moduleHolder, ex))
                .onErrorComplete();
    }
}
