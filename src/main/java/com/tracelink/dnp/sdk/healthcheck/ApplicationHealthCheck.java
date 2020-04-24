package com.tracelink.dnp.sdk.healthcheck;

import com.google.common.collect.Lists;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Objects;

public class ApplicationHealthCheck {
    private static ApplicationHealthCheck INSTANCE;
    private final List<HealthCheck> healthChecksList = Lists.newArrayList();
    private final HealthCheck<Boolean> healthChecksManager;

    private ApplicationHealthCheck(Vertx vertx, Long aggregateChecksUpdateFrequency) {
        HealthCheck.HealthCheckConfigs configs = new HealthCheck.HealthCheckConfigs()
                .withName("GeneralHealthCheck")
                .withVertx(vertx)
                .withMillisecondsFrequency(aggregateChecksUpdateFrequency);
        healthChecksManager = new HealthCheck<>(configs) {
            @Override
            protected Handler<Promise<Boolean>> getCheckCommand() {
                return event -> {
                    if (healthChecksList.isEmpty() || healthChecksList.stream().allMatch(HealthCheck::isHealthy)) {
                        event.complete();
                    } else {
                        event.fail(StringUtils.EMPTY);
                    }
                };
            }
        };
        //verifying health checks every second
        healthChecksManager.start();
    }

    /**
     * @param vertx                          the core vertex.
     * @param aggregateChecksUpdateFrequency the frequency in millisecond at which the aggregated health check
     *                                       is performed. Note that each HealthCheck registered with this class runs
     *                                       on its own timer with its own frequency interval.
     */
    public static synchronized void init(Vertx vertx, Long aggregateChecksUpdateFrequency) {
        if (Objects.isNull((INSTANCE))) {
            INSTANCE = new ApplicationHealthCheck(vertx, aggregateChecksUpdateFrequency);
        }
    }

    /**
     * @return true if all registered HealthChecks are healthy. False otherwise.
     */
    public static boolean isHealthy() {
        return Objects.nonNull(INSTANCE) && INSTANCE.healthChecksManager.isHealthy();
    }

    /**
     * @param healthChecks the HealthChecks to be registered with this class.
     *                     Once registered the HealthChecks are automatically started.
     */
    public static void register(HealthCheck... healthChecks) {
        if (Objects.isNull((INSTANCE))) {
            throw new IllegalStateException("The ApplicationHealthCheck has not been initialized yet");
        }
        var newHealthChecks = Lists.newArrayList(healthChecks);
        newHealthChecks.removeIf(INSTANCE.healthChecksList::contains);
        INSTANCE.healthChecksList.addAll(newHealthChecks);
        newHealthChecks.forEach(HealthCheck::start);
    }

    /**
     * @param healthChecks the HealthChecks to be unregistered from this class.
     *                     Once unregistered the HealthChecks are automatically stopped.
     */
    public static void unregister(HealthCheck... healthChecks) {
        if (Objects.isNull((INSTANCE))) {
            throw new IllegalStateException("The ApplicationHealthCheck has not been initialized yet");
        }
        var healthChecksToRemove = Lists.newArrayList(healthChecks);
        INSTANCE.healthChecksList.removeAll(healthChecksToRemove);
        healthChecksToRemove.forEach(HealthCheck::stop);
    }
}
