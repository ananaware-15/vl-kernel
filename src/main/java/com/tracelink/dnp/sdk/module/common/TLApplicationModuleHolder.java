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
import io.vertx.core.json.JsonObject;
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

    Completable onConfigChange(TLContext context);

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

        CircuitBreakerOptions circuitBreakerOptions = new CircuitBreakerOptions();
        circuitBreakerOptions.setMaxFailures(moduleContext.getModuleHealthcheck().getMaxFailures());
        circuitBreakerOptions.setTimeout(moduleContext.getModuleHealthcheck().getTimeout());

        return Completable.fromRunnable(() -> {
            HealthCheck.HealthCheckConfigs<?> configs = new HealthCheck.HealthCheckConfigs<>()
                    .withName(moduleContext.getModuleName())
                    .withId(moduleContext.moduleHash())
                    .withMillisecondsFrequency(moduleContext.getModuleHealthcheck().getMilliSecondFrequency())
                    .withCircuitBreakerOptions(circuitBreakerOptions)
                    .withVertx(VertxUtils.getInstance().getVertx().map(Vertx::getDelegate).orElseThrow());
            ModuleHealthCheck moduleHealthCheck = new ModuleHealthCheck(configs, context, moduleContext, this);
            ApplicationHealthCheck.register(moduleHealthCheck);
        });
    }

    class ModuleHealthCheck extends HealthCheck<Void> {
        protected final TLContext context;
        protected final TLApplicationModuleHolder holder;
        protected final ModuleContext moduleContext;

        /**
         * @param configs the configurations for this HealthCheck.
         */
        private ModuleHealthCheck(HealthCheckConfigs<?> configs, TLContext context,
                                  ModuleContext moduleContext, TLApplicationModuleHolder holder) {
            super(configs);
            this.context = context;
            this.moduleContext = moduleContext;
            this.holder = holder;
        }

        /**
         * Gets the health check status.
         * @return Json Object containing the health check status information.
         */
        @Override
        public JsonObject getHealthCheckStatus() {
            JsonObject healthStatus = super.getHealthCheckStatus();

            healthStatus.put("manifestId", this.moduleContext.getManifestId());
            healthStatus.put("appversionId", this.moduleContext.getAppversionId());
            healthStatus.put("appName", this.moduleContext.getAppName());
            healthStatus.put("applicationId", this.moduleContext.getApplicationId());
            healthStatus.put("moduleName", this.moduleContext.getModuleName());
            healthStatus.put("moduleType", this.moduleContext.getModuleType());

            return healthStatus;
        }

        @Override
        protected Handler<Promise<Void>> getCheckCommand() {
            return voidPromise -> holder.doHealthCheck(this.context)
                    .doOnComplete(voidPromise::complete)
                    .doOnError(voidPromise::fail)
                    .subscribe();
        }
    }
}
