package com.tracelink.dnp.sdk.health.check;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

public class ApplicationHealthCheck {
    private static ApplicationHealthCheck INSTANCE;
    private final ContextLogger logger;
    private final Map<Integer, HealthCheck<?>> healthChecksMap = Maps.newHashMap();
    private final HealthCheck<Boolean> appAndModulesHealthChecksManager;
    private final HealthCheck<Boolean> appHealthChecksManager;
    private static final InitializationHealthCheck NOT_INITIALIZED_HEALTH_CHECK = new InitializationHealthCheck();
    private static final List<Integer> APP_HEALTH_CHECKS_IDS = Lists.newArrayList(
            TldbHealthCheck.NAME.hashCode(),
            OpaHealthCheck.NAME.hashCode(),
            RedisHealthCheck.NAME.hashCode(),
            KafkaHealthCheck.NAME.hashCode(),
            S3HealthCheck.NAME.hashCode(),
            ElasticsearchHealthCheck.NAME.hashCode());

    private ApplicationHealthCheck(Vertx vertx,
                                   ContextLogger logger,
                                   Long aggregateChecksUpdateFrequency) {
        this.logger = logger;

        HealthCheck.HealthCheckConfigs<?> appAndModulesHealthCheckConfigs = new HealthCheck.HealthCheckConfigs<>()
                .withName("GeneralHealthCheck")
                .withVertx(vertx)
                .withLogger(logger)
                //log failures every 5 minutes
                .withFailsLoggingPeriod(
                        (int) Math.max(300L, (300L / Math.max(1L, aggregateChecksUpdateFrequency / 1000L))))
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

        // verifying health checks every second
        appAndModulesHealthChecksManager.start();

        HealthCheck.HealthCheckConfigs<?> appHealthCheckConfigs = new HealthCheck.HealthCheckConfigs<>()
                .withName("AppDefaultHealthCheck")
                .withVertx(vertx)
                .withLogger(logger)
                .withFailsLoggingPeriod(Integer.MAX_VALUE)//never log for this health check. The General one will do.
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

        // verifying health checks every second
        appHealthChecksManager.start();
    }

    /**
     * @param vertx                          the core vertex.
     * @param logger                         context logger
     * @param aggregateChecksUpdateFrequency the frequency in millisecond at which the aggregated health check
     *                                       is performed. Note that each HealthCheck registered with this class runs
     *                                       on its own timer with its own frequency interval.
     */
    public static synchronized void init(Vertx vertx,
                                         ContextLogger logger,
                                         Long aggregateChecksUpdateFrequency) {
        if (Objects.isNull(INSTANCE)) {
            INSTANCE = new ApplicationHealthCheck(vertx, logger, aggregateChecksUpdateFrequency);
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
     * Gets the application health check status and all associated health check statuses.
     * <pre>
     *                     {
     *                         "appIsHealthy": true,
     *                         "healthCheckStatuses": {
     *                             "id": {
     *                                 "id": 123,
     *                                 "isHealthy": true,
     *                                 "failureReason": "",
     *                                 // module metadata
     *                             }
     *                         }
     *                     }
     * </pre>
     *
     * @return Json string of health check status.
     */
    public static String getHealthCheckStatus() {

        JsonObject healthCheckStatuses = new JsonObject();

        if (Objects.nonNull(INSTANCE)) {
            INSTANCE.healthChecksMap.values()
                    .stream().forEach(h -> healthCheckStatuses.put(h.id.toString(), h.getHealthCheckStatus()));
        }

        JsonObject healthStatus = getAppHealthCheckStatusJson(healthCheckStatuses);
        return healthStatus.toString();
    }

    /**
     * Gets the application health check status and a specific health check's status by id.
     *
     * @param healthCheckId - The health check id.
     * @return Json string of health check status.
     */
    public static String getHealthCheckStatus(Integer healthCheckId) {
        JsonObject healthCheckStatus = Optional.ofNullable(INSTANCE.healthChecksMap.get(healthCheckId))
                .map(h -> new JsonObject(Map.of(h.id.toString(), h.getHealthCheckStatus())))
                .orElseGet(() -> {
                    JsonObject notFound = new JsonObject();
                    notFound.put("id", healthCheckId);
                    notFound.put("isHealthy", null);
                    notFound.put("failureReason", "HealthCheck with id not found.");
                    return new JsonObject(Map.of(healthCheckId.toString(), notFound));
                });

        JsonObject healthStatus = getAppHealthCheckStatusJson(healthCheckStatus);
        return healthStatus.toString();
    }

    /**
     * Get the list of failed health checks names and reasons.
     *
     * @param healthCheckId - The health check ID
     * @return a list of failed health checks names and reasons
     */
    public static List<Pair<String, String>> getFailedHealthChecksNamesAndReasons(int healthCheckId) {
        List<HealthCheck<?>> unhealthy = Lists.newArrayList();
        if (Objects.nonNull(INSTANCE)) {
            // Include the given health check if it is not healthy
            HealthCheck<?> customHealthCheck = INSTANCE.healthChecksMap.get(healthCheckId);
            if (Objects.isNull(customHealthCheck)) {
                unhealthy.add(NOT_INITIALIZED_HEALTH_CHECK);
            } else if (!customHealthCheck.isHealthy()) {
                unhealthy.add(customHealthCheck);
            }

            // Include the system health checks if they are not healthy
            APP_HEALTH_CHECKS_IDS.stream()
                    .map(INSTANCE.healthChecksMap::get)
                    .filter(Objects::nonNull)
                    .filter(hc -> !hc.isHealthy())
                    .forEach(unhealthy::add);
        } else {
            unhealthy.add(NOT_INITIALIZED_HEALTH_CHECK);
        }

        return unhealthy.stream()
                .map(hc -> Pair.of(hc.name, hc.getFailureReason()))
                .collect(Collectors.toList());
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
        healthChecksToRemove.forEach(hCheck -> {
            hCheck.stop();
            INSTANCE.logger.info("Stopped application health check [{}]", hCheck.name);
        });
    }

    private static JsonObject getAppHealthCheckStatusJson(JsonObject healthCheckStatuses) {
        JsonObject healthStatus = new JsonObject();

        healthStatus.put("appIsHealthy", isHealthy());
        healthStatus.put("healthCheckStatuses", healthCheckStatuses);

        return healthStatus;
    }
}
