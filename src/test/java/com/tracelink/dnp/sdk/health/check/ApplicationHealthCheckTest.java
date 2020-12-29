package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class ApplicationHealthCheckTest {
    private final Long updateFrequency = 100L;
    private final String failureReason = "Because I want it to fail";

    @Test
    public void isHealthy() {
        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                        .setEnabled(true);

        VertxOptions options = new VertxOptions().setMetricsOptions(micrometerMetricsOptions);

        Vertx vertx = Vertx.vertx(options);

        //Clearing the ApplicationHealthCheck INSTANCE in case it was already initialized.
        Try.run(() -> FieldUtils.writeDeclaredStaticField(ApplicationHealthCheck.class, "INSTANCE", null, true));

        //the ApplicationHealthCheck is not initialized yet so it should return false
        assertFalse(ApplicationHealthCheck.isHealthy());
        assertNotNull(ApplicationHealthCheck.getFailureReason());

        ApplicationHealthCheck.init(vertx, updateFrequency + 1);
        //the ApplicationHealthCheck is initialized and no health checks are registered therefore it should be healthy
        assertTrue(ApplicationHealthCheck.isHealthy());
        assertTrue(StringUtils.isEmpty(ApplicationHealthCheck.getFailureReason()));

        HealthCheck<?> badHealthCheck = createHealthCheck(vertx, false, "badHealthCheck");
        ApplicationHealthCheck.register(badHealthCheck);

        Try.run(() -> Thread.sleep(updateFrequency + 100));
        //the ApplicationHealthCheck should not be healthy because of the badHealthCheck
        assertFalse(ApplicationHealthCheck.isHealthy());
        assertTrue(ApplicationHealthCheck.getFailureReason().contains(failureReason));
        assertFalse(ApplicationHealthCheck.isHealthy(badHealthCheck.id));

        HealthCheck<?> goodHealthCheck = createHealthCheck(vertx, true, TldbHealthCheck.NAME);
        ApplicationHealthCheck.register(goodHealthCheck);

        Try.run(() -> Thread.sleep(updateFrequency + 100));
        //the ApplicationHealthCheck should still not be healthy
        //because the aggregation results of the badHealthCheck and goodHealthCheck still bad.
        assertFalse(ApplicationHealthCheck.isHealthy());
        assertTrue(ApplicationHealthCheck.getFailureReason().contains(failureReason));
        assertTrue(ApplicationHealthCheck.isHealthy(goodHealthCheck.id));

        ApplicationHealthCheck.unregister(badHealthCheck);
        Try.run(() -> Thread.sleep(updateFrequency + 100));
        //the ApplicationHealthCheck should be healthy because the badHealthCheck has been unregistered
        assertTrue(ApplicationHealthCheck.isHealthy());
        assertTrue(StringUtils.isEmpty(ApplicationHealthCheck.getFailureReason()));

        vertx.close();
    }

    private HealthCheck<?> createHealthCheck(Vertx vertx, boolean goodOne, String name) {
        HealthCheck.HealthCheckConfigs<?> configs = new HealthCheck.HealthCheckConfigs<>()
                .withName(name)
                .withVertx(vertx)
                .withMillisecondsFrequency(updateFrequency);
        return new HealthCheck<Boolean>(configs) {
            private final boolean isGood = goodOne;

            @Override
            protected Handler<Promise<Boolean>> getCheckCommand() {
                return isGood ? Promise::complete : event -> event.fail(new Exception(failureReason));
            }
        };
    }
}