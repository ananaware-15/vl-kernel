package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;

/**
 * This class is an implementation of {@link HealthCheck} to checks the health of S3.
 */
public class S3HealthCheck extends HealthCheck<String> {
    public static final String NAME = "S3HealthCheck";
    public static final String KEY_RELATIVE = "healthCheck";
    public static final String DEFAULT = "default";
    public static final String PING_RESP = "PONG";
    public static final String S3_HEALTH_CHECK_SUCCESSFUL = "S3HealthCheck successful";
    public static final String S3_HEALTH_CHECK_IS_STARTED = "S3HealthCheck is started";

    private final DnpContextRx dnpContextRx;

    /**
     * Constructor for S3 health check.
     *
     * @param vertx        : Vertx instance
     * @param logger       : Context logger
     * @param dnpContextRx : Dnp rx context
     */
    public S3HealthCheck(Vertx vertx, ContextLogger logger, DnpContextRx dnpContextRx) {
        super(new HealthCheckConfigs<>()
                .withName(NAME)
                .withVertx(vertx.getDelegate())
                .withMillisecondsFrequency(60000L)
                .withLogger(logger));
        this.dnpContextRx = dnpContextRx;
        logger.info(S3_HEALTH_CHECK_IS_STARTED);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected Handler<Promise<String>> getCheckCommand() {
        return promise -> Try.run(() -> dnpContextRx.worldview().s3()
                        .doesObjectExist(S3TypeEnum.DYNAMIC, KEY_RELATIVE)
                        .doOnSuccess(resp -> {
                            logger.debug(S3_HEALTH_CHECK_SUCCESSFUL);
                            promise.complete(PING_RESP);
                        })
                        .doOnError(promise::fail)
                        .subscribeOn(Schedulers.io())
                        .subscribe())
                .onFailure(promise::fail);
    }
}
