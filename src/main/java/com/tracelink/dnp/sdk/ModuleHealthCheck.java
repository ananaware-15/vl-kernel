package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.check.HealthCheck;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Handler;
import io.vertx.core.Promise;

import java.net.InetAddress;

class ModuleHealthCheck extends HealthCheck<Void> {
    protected final TLContext context;
    protected final TLApplicationModuleHolder holder;
    protected final ModuleContext moduleContext;

    /**
     * @param configs the configurations for this HealthCheck.
     */
    ModuleHealthCheck(HealthCheckConfigs<?> configs,
                      TLContext context,
                      ModuleContext moduleContext,
                      TLApplicationModuleHolder holder) {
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
    public io.vertx.core.json.JsonObject getHealthCheckStatus() {
        io.vertx.core.json.JsonObject healthStatus = super.getHealthCheckStatus();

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
        return voidPromise -> holder.onHealthCheck(this.context)
                .doOnComplete(voidPromise::complete)
                .doOnError(voidPromise::fail)
                .subscribe();
    }
}
