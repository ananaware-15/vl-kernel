package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.check.HealthCheck;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonObject;

import java.net.InetAddress;
import java.util.function.Supplier;

class ModuleHealthCheck extends HealthCheck<Void> {
    private final ModuleContext moduleContext;
    private final TLApplicationModuleHolder holder;
    private final Supplier<Maybe<TLContext>> contextCreator;

    /**
     * Construct ModuleHealthCheck.
     *
     * @param configs        - Configuration for this HealthCheck
     * @param moduleContext  - Module context
     * @param holder         - Application module holder (has the health check callback)
     * @param contextCreator - Callback to create the TL Context
     */
    ModuleHealthCheck(HealthCheckConfigs<?> configs,
                      ModuleContext moduleContext,
                      TLApplicationModuleHolder holder,
                      Supplier<Maybe<TLContext>> contextCreator) {
        super(configs);
        this.moduleContext = moduleContext;
        this.holder = holder;
        this.contextCreator = contextCreator;
    }

    /**
     * Gets the health check status.
     *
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
        healthStatus.put("hostName", Try.of(InetAddress::getLocalHost).map(InetAddress::getHostName).orElse(""));

        return healthStatus;
    }

    @Override
    protected Handler<Promise<Void>> getCheckCommand() {
        return voidPromise -> contextCreator.get()
                .flatMapCompletable(holder::onHealthCheck)
                .doOnComplete(voidPromise::complete)
                .doOnError(voidPromise::fail)
                .subscribeOn(Schedulers.io())
                .subscribe();
    }
}
