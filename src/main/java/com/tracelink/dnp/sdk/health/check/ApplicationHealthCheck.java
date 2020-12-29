package com.tracelink.dnp.sdk.health.check;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

public class ApplicationHealthCheck {
    private static ApplicationHealthCheck INSTANCE;
    private final Map<Integer, HealthCheck<?>> healthChecksMap = Maps.newHashMap();
    private final HealthCheck<Boolean> appAndModulesHealthChecksManager;
    private final HealthCheck<Boolean> appHealthChecksManager;
    private static final List<Integer> APP_HEALTH_CHECKS_IDS = Lists.newArrayList(TldbHealthCheck.NAME.hashCode());

    private ApplicationHealthCheck(Vertx vertx, Long aggregateChecksUpdateFrequency) {
        HealthCheck.HealthCheckConfigs<?> appAndModulesHealthCheckConfigs = new HealthCheck.HealthCheckConfigs<>()
                .withName("GeneralHealthCheck")
                .withVertx(vertx)
                .withMillisecondsFrequency(aggregateChecksUpdateFrequency);
        appAndModulesHealthChecksManager = new HealthCheck<>(appAndModulesHealthCheckConfigs) {
            @Override
            protected Handler<Promise<Boolean>> getCheckCommand() {
                return event -> {
                    if (healthChecksMap.isEmpty()
                            || healthChecksMap.values().stream().allMatch(HealthCheck::isHealthy)) {
                        event.complete();
                    } else {
                        String failReasons = healthChecksMap.values().stream()
                                .filter(hCheck -> !hCheck.isHealthy())
                                .map(hCheck -> hCheck.name + " failed with error: " + hCheck.getFailureReason())
                                .collect(Collectors.joining("\n"));
                        event.fail(StringUtils.defaultString(failReasons, "Unknown failure"));
                    }
                };
            }
        };
        //verifying health checks every second
        appAndModulesHealthChecksManager.start();

        HealthCheck.HealthCheckConfigs<?> appHealthCheckConfigs = new HealthCheck.HealthCheckConfigs<>()
                .withName("AppDefaultHealthCheck")
                .withVertx(vertx)
                .withMillisecondsFrequency(aggregateChecksUpdateFrequency);
        appHealthChecksManager = new HealthCheck<>(appHealthCheckConfigs) {
            @Override
            protected Handler<Promise<Boolean>> getCheckCommand() {
                return event -> {
                    var appHealthChecks = MapUtils.isEmpty(healthChecksMap)
                                          ? null
                                          : APP_HEALTH_CHECKS_IDS.stream()
                                                  .map(healthChecksMap::get)
                                                  .filter(Objects::nonNull)
                                                  .collect(Collectors.toList());
                    if (CollectionUtils.isEmpty(appHealthChecks)
                            || appHealthChecks.stream().allMatch(HealthCheck::isHealthy)) {
                        event.complete();
                    } else {
                        event.fail(StringUtils.EMPTY);
                    }
                };
            }
        };
        //verifying health checks every second
        appHealthChecksManager.start();
    }

    /**
     * @param vertx                          the core vertex.
     * @param aggregateChecksUpdateFrequency the frequency in millisecond at which the aggregated health check
     *                                       is performed. Note that each HealthCheck registered with this class runs
     *                                       on its own timer with its own frequency interval.
     */
    public static synchronized void init(Vertx vertx, Long aggregateChecksUpdateFrequency) {
        if (Objects.isNull(INSTANCE)) {
            INSTANCE = new ApplicationHealthCheck(vertx, aggregateChecksUpdateFrequency);
        }
    }

    /**
     * The overall HealthCheck of the app. This includes the app health checks as well as modules health checks.
     *
     * @return true if all registered HealthChecks are healthy. False otherwise.
     */
    public static boolean isHealthy() {
        return Objects.nonNull(INSTANCE) && INSTANCE.appAndModulesHealthChecksManager.isHealthy();
    }

    /**
     * The HealthCheck of the specified health check and the app health checks (like tldb).
     *
     * @param healthCheckId the id of the health check. Usually this will be the module hash.
     * @return true if all registered HealthChecks are healthy. False otherwise.
     */
    public static boolean isHealthy(int healthCheckId) {
        return Objects.nonNull(INSTANCE)
                && isItHealthy(healthCheckId)
                && INSTANCE.appHealthChecksManager.isHealthy();
    }

    private static boolean isItHealthy(int healthCheckId) {
        return Optional.ofNullable(INSTANCE.healthChecksMap.get(healthCheckId))
                .map(HealthCheck::isHealthy)
                .orElse(false);
    }

    /**
     * The overall HealthCheck failure reason for the entire app. This includes the app health checks failure reasons
     * as well as modules health checks failure reasons.
     *
     * @return the failure reason if the ApplicationHealthCheck is not healthy or has not been initialized yet.
     *         null otherwise.
     */
    public static String getFailureReason() {
        return isHealthy()
               ? StringUtils.EMPTY
               : Objects.nonNull(INSTANCE)
                 ? INSTANCE.appAndModulesHealthChecksManager.getFailureReason()
                 : "The ApplicationHealthCheck has not been initialized yet";
    }

    /**
     * @param healthChecks the HealthChecks to be registered with this class.
     *                     Once registered the HealthChecks are automatically started.
     */
    public static void register(HealthCheck<?>... healthChecks) {
        if (Objects.isNull(INSTANCE)) {
            throw new IllegalStateException("The ApplicationHealthCheck has not been initialized yet");
        }
        var newHealthChecks = Lists.newArrayList(healthChecks);
        newHealthChecks.removeIf(INSTANCE.healthChecksMap.values()::contains);
        newHealthChecks.forEach(hCheck -> INSTANCE.healthChecksMap.put(hCheck.id, hCheck));
        newHealthChecks.forEach(HealthCheck::start);
    }

    /**
     * @param healthChecks the HealthChecks to be unregistered from this class.
     *                     Once unregistered the HealthChecks are automatically stopped.
     */
    public static void unregister(HealthCheck<?>... healthChecks) {
        if (Objects.isNull((INSTANCE))) {
            throw new IllegalStateException("The ApplicationHealthCheck has not been initialized yet");
        }
        var healthChecksToRemove = Lists.newArrayList(healthChecks);
        healthChecksToRemove.forEach(hCheck -> INSTANCE.healthChecksMap.remove(hCheck.id));
        healthChecksToRemove.forEach(HealthCheck::stop);
    }
}
