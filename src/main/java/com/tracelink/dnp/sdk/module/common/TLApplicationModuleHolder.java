package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.health.check.HealthCheck;
import io.reactivex.Completable;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;

import java.util.Set;

public interface TLApplicationModuleHolder {

    /* -- Annotated information -- */
    Set<String> dataObjects();

    Set<String> nonPersistentObject();

    boolean linking();

    Set<String> linkingOff();

    /* -- App module methods -- */
    Completable onStart(TLContext context);

    default Completable doHealthCheck(TLContext context) {
        // NOTE: each moduleHolder must override this method and call the Module.healthCheck() method.
        return Completable.complete();
    }

    Completable onFinish(TLContext context);

    /**
     * @param context       the startup TlContext.
     * @param moduleContext the module context.
     * @return a completable.
     */
    default Completable createAndRegisterHealthCheck(TLContext context, ModuleContext moduleContext) {

        long healthcheckMilliSecondFrequency = (long) moduleContext.getConfigMap()
                .getOrDefault("healthcheckMilliSecondFrequency", 60000L);

        int healthcheckMaxFailures = (int) moduleContext.getConfigMap()
                .getOrDefault("healthcheckMaxFailures", 3);

        long healthcheckTimeout = (long) moduleContext.getConfigMap()
                .getOrDefault("healthcheckTimeout", 60000L);

        CircuitBreakerOptions circuitBreakerOptions = new CircuitBreakerOptions();
        circuitBreakerOptions.setMaxFailures(healthcheckMaxFailures);
        circuitBreakerOptions.setTimeout(healthcheckTimeout);

        return Completable.fromRunnable(() -> {
            HealthCheck.HealthCheckConfigs<?> configs = new HealthCheck.HealthCheckConfigs<>()
                    .withName(moduleContext.getModuleName())
                    .withId(moduleContext.moduleHash())
                    .withMillisecondsFrequency(healthcheckMilliSecondFrequency)
                    .withCircuitBreakerOptions(circuitBreakerOptions)
                    .withVertx(VertxUtils.getInstance().getVertx().map(Vertx::getDelegate).orElseThrow());
            ModuleHealthCheck moduleHealthCheck = new ModuleHealthCheck(configs, context, this);
            ApplicationHealthCheck.register(moduleHealthCheck);
        });
    }

    class ModuleHealthCheck extends HealthCheck<Void> {
        protected final TLContext context;
        protected final TLApplicationModuleHolder holder;

        /**
         * @param configs the configurations for this HealthCheck.
         */
        private ModuleHealthCheck(HealthCheckConfigs<?> configs, TLContext context, TLApplicationModuleHolder holder) {
            super(configs);
            this.context = context;
            this.holder = holder;
        }

        @Override
        protected Handler<Promise<Void>> getCheckCommand() {
            return voidPromise -> holder.doHealthCheck(this.context);
        }
    }
}
