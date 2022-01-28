package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.sdk.utils.LoggerFactory;
import io.vertx.core.Handler;
import io.vertx.core.Promise;

/**
 * Only used if health check fails because ApplicationHealthCheck is not initialized.
 */
class InitializationHealthCheck extends HealthCheck<Boolean> {
    private static final String NAME = "InitializationHealthCheck";

    InitializationHealthCheck() {
        super(new HealthCheckConfigs<>()
                .withName(NAME)
                .withVertx(VertxUtils.getInstance().getVertx().get().getDelegate())
                .withLogger(LoggerFactory.createStartUpLogger(InitializationHealthCheck.class, null))
                .withFailsLoggingPeriod(Integer.MAX_VALUE));
    }

    @Override
    protected Handler<Promise<Boolean>> getCheckCommand() {
        return promise -> promise.complete(true);
    }

    @Override
    public String getFailureReason() {
        return "ApplicationHealthCheck is not initialized";
    }
}
