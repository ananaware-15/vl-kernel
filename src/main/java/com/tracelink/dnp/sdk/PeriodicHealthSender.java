package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.healthmonitor.modulehealthdatav1.Data;
import com.tracelink.dnp.pojos.healthmonitor.modulehealthdatav1.HealthMonitorModuleHealthDataV1;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.JsonObject;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class PeriodicHealthSender {

    private final List<TLApplicationVerticle.InternalDelegate> delegates;
    private final ContextLogger logger;
    private Long timerId;
    private AtomicInteger moduleHealth = null;

    /**
     * Construct DefaultHealthScheduler.
     *
     * @param delegates - List of application verticle delegates
     * @param logger    - Context logger
     */
    PeriodicHealthSender(List<TLApplicationVerticle.InternalDelegate> delegates, ContextLogger logger) {
        this.delegates = delegates;
        this.logger = logger;
    }

    public Long getTimerId() {
        return timerId;
    }

    /**
     * @return Completable
     */
    public Completable schedulePeriodicHealthCheck() {
        logger.info("Scheduling publishHealthEnabled : " + EnvironmentUtils.isPublishHealthEnabled());
        return findDelegateRx()
                .map(rxDelegate -> rxDelegate.startupContext)
                .map(DnpContextRx.class::cast)
                .map(ctx -> EnvironmentUtils.isPublishHealthEnabled() ? ctx.timer()
                        .schedulePeriodicTask(getPublishHealthTimerDelay(ctx), this::publishModuleHealths) : null)
                .onSuccess(timerId -> this.timerId = timerId)
                .onFailure(e -> logger.error("Error scheduling periodic health check" + e))
                .toMaybe()
                .ignoreElement();
    }


    private void publishModuleHealths(DnpContextRx context) {
        delegates.stream()
                .map(delegate -> delegate.getModuleHealthChecks())
                .flatMap(Collection::stream)
                .forEach(moduleHealthCheck -> {
                    publishModuleHealth(context, moduleHealthCheck).subscribeOn(Schedulers.io()).subscribe();
                });
    }

    private Completable publishModuleHealth(DnpContextRx context, ModuleHealthCheck moduleHealthCheck) {
        JsonObject moduleHealthStatus = moduleHealthCheck.getHealthCheckStatus();
        logger.debug("Sending periodic health check " + moduleHealthStatus);

        HealthMonitorModuleHealthDataV1 healthMonitorModuleHealthDataV1 = new HealthMonitorModuleHealthDataV1()
                .withData(new Data()
                        .withApplicationName(moduleHealthStatus.getString("appName"))
                        .withApplicationIdentifier(moduleHealthStatus.getString("applicationId"))
                        .withApplicationVersionIdentifier(moduleHealthStatus.getString("appversionId"))
                        .withIsHealthy(moduleHealthStatus.getBoolean("isHealthy"))
                        .withFailureReason(moduleHealthStatus.getString("failureReason"))
                        .withHealthCheckName(moduleHealthStatus.getString("healthCheckName"))
                        .withHost(moduleHealthStatus.getString("hostName"))
                        .withManifestIdentifier(moduleHealthStatus.getString("manifestId"))
                        .withModuleName(moduleHealthStatus.getString("moduleName"))
                        .withModuleType(Data.ModuleType.valueOf(moduleHealthStatus.getString("moduleType")))
                        .withHost(moduleHealthStatus.getString("hostName")));
        return context.transport().messages()
                .publishFact("app-health-monitor:module-health-notification-messageType:v1",
                        healthMonitorModuleHealthDataV1)
                .doOnError(ex -> logger.error("Failed to send health status for module ["
                        + moduleHealthStatus.getString("moduleName") + "] "  , ex));
    }

    private Try<DnpApplicationVerticleDelegateRx> findDelegateRx() {
        var optionalDel = delegates.stream()
                .filter(delegate -> delegate instanceof DnpApplicationVerticleDelegateRx)
                .findFirst();

        return Try.fromOptional(optionalDel)
                .map(DnpApplicationVerticleDelegateRx.class::cast);
    }

    private Integer getPublishHealthTimerDelay(DnpContextRx dnpContextRx) {
        Integer publishHealthTimerDelay =
                dnpContextRx.configuration().getValue("publishHealthTimerDelay", 60000, Integer.class);
        return publishHealthTimerDelay;
    }

}
