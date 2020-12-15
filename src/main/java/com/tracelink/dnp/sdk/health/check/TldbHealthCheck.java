package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.health.check.HttpHealthCheck;
import io.vertx.core.Vertx;
import io.vertx.core.http.RequestOptions;

public class TldbHealthCheck extends HttpHealthCheck {

    /**
     * @param vertx  the core vertex.
     * @param logger the logger.
     */
    public TldbHealthCheck(Vertx vertx, ContextLogger logger) {
        super(new HttpHealthCheckConfigs()
                .withName("TldbHealthCheck")
                .withVertx(vertx)
                .withRequestOptions(new RequestOptions().setHost("localhost").setPort(8888).setURI("/health-check"))
                .withMillisecondsFrequency(60000L)
                .withRequestTimeout(30000L)
                .withLogger(logger));
    }
}
