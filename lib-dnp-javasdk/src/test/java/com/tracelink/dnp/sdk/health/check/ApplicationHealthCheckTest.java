package com.tracelink.dnp.sdk.health.check;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.health.liveness.LivenessStatus;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.powermock.api.mockito.PowerMockito;

import java.util.List;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class ApplicationHealthCheckTest {
    private final Long updateFrequency = 100L;
    private final String failureReason = "Because I want it to fail";
    private final ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
    private final List<HealthCheck<?>> healthChecksToUnregister = Lists.newArrayList();
    private Vertx vertx;

    @BeforeClass
    public static void beforeAll() {
        Vertx delegate = PowerMockito.mock(Vertx.class);
        io.vertx.reactivex.core.Vertx vertx = PowerMockito.mock(io.vertx.reactivex.core.Vertx.class);
        PowerMockito.when(vertx.getDelegate()).thenReturn(delegate);
        VertxUtils.getInstance().init(vertx);
    }

    @Before
    public void beforeEach() {
        healthChecksToUnregister.clear();

        MicrometerMetricsOptions micrometerMetricsOptions = new MicrometerMetricsOptions()
                .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                .setEnabled(true);
        BackendRegistries.setupBackend(micrometerMetricsOptions);

        VertxOptions options = new VertxOptions().setMetricsOptions(micrometerMetricsOptions);
        vertx = Vertx.vertx(options);
    }

    @After
    public void afterEach() {
        healthChecksToUnregister.forEach(ApplicationHealthCheck::unregister);
        vertx.close();
    }

    @Test
    public void isHealthy() {
        //Clearing the ApplicationHealthCheck INSTANCE in case it was already initialized.
        Try.run(() -> FieldUtils.writeDeclaredStaticField(ApplicationHealthCheck.class, "INSTANCE", null, true));

        //the ApplicationHealthCheck is not initialized yet so it should return false
        assertFalse(ApplicationHealthCheck.isHealthy());

        JsonObject expectedBeforeInitHealthStatus = getHealthStatusesDefault(false);

        String actualBeforeInitHealthStatus = ApplicationHealthCheck.getHealthCheckStatus();
        assertEquals(expectedBeforeInitHealthStatus.toString(), actualBeforeInitHealthStatus);

        ApplicationHealthCheck.init(vertx, logger, updateFrequency + 1);
        //the ApplicationHealthCheck is initialized and no health checks are registered therefore it should be healthy
        assertTrue(ApplicationHealthCheck.isHealthy());

        JsonObject expectedAfterInitHealthStatus = getHealthStatusesDefault(true);

        String actualAfterInitHealthStatus = ApplicationHealthCheck.getHealthCheckStatus();
        assertEquals(expectedAfterInitHealthStatus.toString(), actualAfterInitHealthStatus);

        HealthCheck<?> badHealthCheck = createHealthCheck(vertx, false, "badHealthCheck");
        ApplicationHealthCheck.register(badHealthCheck);
        healthChecksToUnregister.add(badHealthCheck);

        TestUtils.sleep(updateFrequency + 1000);
        //the ApplicationHealthCheck should not be healthy because of the badHealthCheck
        assertFalse(ApplicationHealthCheck.isHealthy());
        assertFalse(ApplicationHealthCheck.isHealthy(badHealthCheck.id));

        JsonObject expectedBadHealthCheckHealthStatus = getHealthStatusesDefault(false);

        // Add bad health check status to application statuses
        addHealthCheckStatus(expectedBadHealthCheckHealthStatus, badHealthCheck);

        String actualBadHealthCheckHealthStatusAll = ApplicationHealthCheck.getHealthCheckStatus();
        assertEquals(expectedBadHealthCheckHealthStatus.toString(), actualBadHealthCheckHealthStatusAll);

        String actualBadHealthCheckHealthStatusSingle = ApplicationHealthCheck.getHealthCheckStatus(badHealthCheck.id);
        assertEquals(expectedBadHealthCheckHealthStatus.toString(), actualBadHealthCheckHealthStatusSingle);

        LivenessStatus livenessStatus = LivenessManager.getInstance().getLivenessStatus();
        assertFalse(livenessStatus.getIsAlive());
        assertEquals(badHealthCheck.getFailureReason(), livenessStatus.getReasonCode());

        HealthCheck<?> goodHealthCheck = createHealthCheck(vertx, true, "TestHealthCheck");
        ApplicationHealthCheck.register(goodHealthCheck);
        healthChecksToUnregister.add(goodHealthCheck);

        // Add good health check status to application statuses
        addHealthCheckStatus(expectedBadHealthCheckHealthStatus, goodHealthCheck);

        TestUtils.sleep(updateFrequency + 100);
        //the ApplicationHealthCheck should still not be healthy
        //because the aggregation results of the badHealthCheck and goodHealthCheck still bad.
        assertFalse(ApplicationHealthCheck.isHealthy());
        assertTrue(ApplicationHealthCheck.isHealthy(goodHealthCheck.id));

        String actualBadAndGoodHealthCheckHealthStatusAll = ApplicationHealthCheck.getHealthCheckStatus();
        assertEquals(expectedBadHealthCheckHealthStatus.toString(), actualBadAndGoodHealthCheckHealthStatusAll);

        JsonObject expectedUnhealthyApplicationHealthCheckWithGoodHealthCheck = getHealthStatusesDefault(false);
        addHealthCheckStatus(expectedUnhealthyApplicationHealthCheckWithGoodHealthCheck, goodHealthCheck);

        String actualBadAndGoodHealthCheckHealthStatusSingle = ApplicationHealthCheck
                .getHealthCheckStatus(goodHealthCheck.id);
        assertEquals(expectedUnhealthyApplicationHealthCheckWithGoodHealthCheck.toString(),
                actualBadAndGoodHealthCheckHealthStatusSingle);

        ApplicationHealthCheck.unregister(badHealthCheck);
        healthChecksToUnregister.remove(badHealthCheck);

        JsonObject expectedApplicationHealthyStatus = getHealthStatusesDefault(true);
        addHealthCheckStatus(expectedApplicationHealthyStatus, goodHealthCheck);

        TestUtils.sleep(updateFrequency + 100);
        //the ApplicationHealthCheck should be healthy because the badHealthCheck has been unregistered
        assertTrue(ApplicationHealthCheck.isHealthy());

        String actualApplicationHealthyStatusAll = ApplicationHealthCheck.getHealthCheckStatus();
        assertEquals(expectedApplicationHealthyStatus.toString(), actualApplicationHealthyStatusAll);

        String actualApplicationHealthyStatusSingle = ApplicationHealthCheck
                .getHealthCheckStatus(goodHealthCheck.id);
        assertEquals(expectedApplicationHealthyStatus.toString(),
                actualApplicationHealthyStatusSingle);

        getHealthCheckStatusOfNotFound();
    }

    @Test
    public void testGetFailedHealthChecksNamesAndReasonsInvalidId() {
        int id = 12345;
        ApplicationHealthCheck.init(vertx, logger, updateFrequency + 1);
        var unhealthy = ApplicationHealthCheck.getFailedHealthChecksNamesAndReasons(id);
        assertThat(unhealthy, is(notNullValue()));
        assertThat(unhealthy.size(), is(1));

        Pair<String, String> pair = unhealthy.get(0);
        InitializationHealthCheck check = new InitializationHealthCheck(id);

        assertThat(pair.getLeft(), is(check.name));
        assertThat(pair.getRight(), is(check.getFailureReason()));
    }

    private void getHealthCheckStatusOfNotFound() {
        Integer notFoundId = -1;

        JsonObject expectedApplicationHealthyStatusWithNotFoundHealthCheck = getHealthStatusesDefault(true);
        JsonObject notFound = new JsonObject();
        notFound.put("id", notFoundId);
        notFound.put("isHealthy", null);
        notFound.put("failureReason", "HealthCheck with id not found.");

        JsonObject healthCheckStatuses = expectedApplicationHealthyStatusWithNotFoundHealthCheck
                .getJsonObject("healthCheckStatuses");

        healthCheckStatuses.put(notFoundId.toString(), notFound);

        String actualApplicationHealthyStatusWithNotFoundHealthCheck = ApplicationHealthCheck
                .getHealthCheckStatus(notFoundId);
        assertEquals(expectedApplicationHealthyStatusWithNotFoundHealthCheck.toString(),
                actualApplicationHealthyStatusWithNotFoundHealthCheck);
    }

    private HealthCheck<?> createHealthCheck(Vertx vertx, boolean goodOne, String name) {
        HealthCheck.HealthCheckConfigs<?> configs = new HealthCheck.HealthCheckConfigs<>()
                .withName(name)
                .withVertx(vertx)
                .withLogger(logger)
                .withMillisecondsFrequency(updateFrequency)
                .withLivenessNotificationFailCount(10);
        return new HealthCheck<Boolean>(configs) {
            private final boolean isGood = goodOne;

            @Override
            protected Handler<Promise<Boolean>> getCheckCommand() {
                return isGood ? Promise::complete : event -> event.fail(new Exception(failureReason));
            }
        };
    }

    private JsonObject getHealthStatusesDefault(boolean appIsHealthy) {
        JsonObject healthStatus = new JsonObject();
        JsonObject healthCheckStatuses = new JsonObject();

        healthStatus.put("appIsHealthy", appIsHealthy);
        healthStatus.put("healthCheckStatuses", healthCheckStatuses);

        return healthStatus;
    }

    private void addHealthCheckStatus(JsonObject healthStatus, HealthCheck<?> healthCheck) {
        JsonObject healthCheckStatus = new JsonObject();
        healthCheckStatus.put("id", healthCheck.id);
        healthCheckStatus.put("healthCheckName", healthCheck.name);
        healthCheckStatus.put("isHealthy", healthCheck.isHealthy());
        healthCheckStatus.put("failureReason", healthCheck.getFailureReason());

        JsonObject healthCheckStatuses = healthStatus.getJsonObject("healthCheckStatuses");

        healthCheckStatuses.put(healthCheck.id.toString(), healthCheckStatus);
    }
}