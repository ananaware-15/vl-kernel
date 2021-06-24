package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.healthmonitor.modulehealthdatav1.Data;
import com.tracelink.dnp.pojos.healthmonitor.modulehealthdatav1.HealthMonitorModuleHealthDataV1;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.tuple.Pair;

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
        System.out.println("Scheduling publishHealthEnabled : " + EnvironmentUtils.isPublishHealthEnabled());
        return findDelegateRx()
                .map(rxDelegate -> rxDelegate.startupContext)
                .map(DnpContextRx.class::cast)
                .map(ctx -> EnvironmentUtils.isPublishHealthEnabled() ? ctx.timer()
                        .schedulePeriodicTask(getPublishHealthTimerDelay(ctx), this::publishModuleHealths) : null)
                .onSuccess(timerId -> this.timerId = timerId)
                .onFailure(e -> System.out.println("Error" + e))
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
        System.out.println("Sending periodic health check " + moduleHealthStatus);

        if (moduleHealth != null) {
            moduleHealth = context.metric().gauge(
                    PeriodicHealthSender.class,
                    "module_health_status",
                    new AtomicInteger(),
                    AtomicInteger::doubleValue,
                    Pair.of("module", moduleHealthStatus.getString("moduleName")),
                    Pair.of("hostName", moduleHealthStatus.getString("hostName")));
        }
        if (moduleHealthStatus.getBoolean("isHealthy")) {
            moduleHealth.set(1);
        } else {
            moduleHealth.set(0);
        }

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
                .publishFact("health-monitor:module-health-notification-messageType:v1",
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
        System.out.println("Inside getPublishHealthTimerDelay ");
        Integer publishHealthTimerDelay =
                dnpContextRx.configuration().getValue("publishHealthTimerDelay", 60000, Integer.class);
        System.out.println("publishHealthTimerDelay " + publishHealthTimerDelay);
        return publishHealthTimerDelay;
    }

}
