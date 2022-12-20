package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.check.ModuleHealthCheck;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import io.reactivex.Completable;
import io.reactivex.Maybe;

import java.util.function.Supplier;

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
     * Start the application module.
     *
     * @param contextCreator - Callback to create the TL Context
     * @return Completable
     */
    public Completable start(Supplier<Maybe<TLContext>> contextCreator) {
        return Completable.defer(() -> startHealthCheck(contextCreator))
                .andThen(Completable.defer(() -> startModule(contextCreator)
                        .doOnError(ex -> moduleHealthCheck.stopHealthCheck())));
    }

    /**
     * Stop the application module.
     *
     * @param contextCreator - Callback to create the TL Context
     * @return Completable
     */
    public Completable stop(Supplier<Maybe<TLContext>> contextCreator) {
        return Completable.defer(this::stopHealthCheck)
                .andThen(Completable.defer(() -> stopModule(contextCreator)));
    }

    /**
     * On configuration change.
     *
     * @param context - DNP Context
     * @return Completable
     */
    public Completable onConfigChange(TLContext context) {
        return moduleHolder.onConfigChange(context);
    }

    @Override
    public String toString() {
        return moduleHolder.toString();
    }

    private Completable startHealthCheck(Supplier<Maybe<TLContext>> contextCreator) {
        return Completable.fromAction(() -> moduleHealthCheck.startHealthCheck(contextCreator, moduleHolder))
                .doOnComplete(() -> logger.info("Successfully started health check for " + moduleHolder))
                .doOnError(ex -> logger.error("Failed to start health check for " + moduleHolder, ex));
    }

    private Completable startModule(Supplier<Maybe<TLContext>> contextCreator) {
        return contextCreator.get()
                .flatMapCompletable(moduleHolder::onStart)
                .doOnError(ex -> logger.error("Failed to start " + moduleHolder, ex));
    }

    private Completable stopHealthCheck() {
        return Completable.fromAction(moduleHealthCheck::stopHealthCheck);
    }

    private Completable stopModule(Supplier<Maybe<TLContext>> contextCreator) {
        return contextCreator.get()
                .flatMapCompletable(moduleHolder::onFinish)
                .doOnError(ex -> logger.error("Failed to stop " + moduleHolder, ex))
                .onErrorComplete();
    }
}
