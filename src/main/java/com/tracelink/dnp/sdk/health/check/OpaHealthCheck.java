package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.vertx.core.Vertx;
import io.vertx.core.http.RequestOptions;

public class OpaHealthCheck extends HttpHealthCheck {
    public static final String NAME = "OpaHealthCheck";

    /**
     * @param vertx  the core vertex.
     * @param logger the logger.
     */
    public OpaHealthCheck(Vertx vertx, ContextLogger logger) {
        super(new HttpHealthCheckConfigs()
                .withName(NAME)
                .withVertx(vertx)
                .withRequestOptions(new RequestOptions().setHost("localhost").setPort(8181).setURI("/health"))
                .withMillisecondsFrequency(60000L)
                .withRequestTimeout(30000L)
                .withLogger(logger));
    }
}