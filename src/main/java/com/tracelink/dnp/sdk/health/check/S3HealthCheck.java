package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * This class is an implementation of {@link HealthCheck} to checks the health of S3.
 */
public class S3HealthCheck extends HealthCheck<String> {
    public static final String NAME = "S3HealthCheck";
    public static final String KEY_RELATIVE = "healthCheck";
    public static final String DEFAULT = "default";
    public static final String PING_RESP = "PONG";
    public static final String DNP_CONTEXT_RX_SINGLE_IS_NOT_INITIALIZED = "dnpContextRxSingle is not initialized";
    public static final String ACQUIRED_DNP_CONTEXT_RX_SINGLE_FOR_HEALTH_CHECK =
            "Acquired dnpContextRxSingle for health check";
    public static final String S3_HEALTH_CHECK_SUCCESSFUL = "S3HealthCheck successful";
    public static final String S3_CLIENT_NOT_INITIALIZED = "S3 client not initialized";

    private final CountDownLatch initLatch = new CountDownLatch(1);
    private DnpContextRx dnpContextRx;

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

        if (Objects.nonNull(dnpContextRx)) {
            this.setDnpContextRx(dnpContextRx);
        } else {
            logger.warn(DNP_CONTEXT_RX_SINGLE_IS_NOT_INITIALIZED);
        }
    }

    /**
     * Setter for {@link DnpContextRx}
     *
     * @param dnpContextRx : Dnp rx context
     */
    private void setDnpContextRx(DnpContextRx dnpContextRx) {
        this.dnpContextRx = dnpContextRx;
        logger.info(ACQUIRED_DNP_CONTEXT_RX_SINGLE_FOR_HEALTH_CHECK);
        initLatch.countDown();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected Handler<Promise<String>> getCheckCommand() {
        return promise -> Try.run(() -> {
            if (initLatch.await(5, TimeUnit.SECONDS)) {
                dnpContextRx.worldview().s3()
                        .doesObjectExist(S3TypeEnum.DYNAMIC, KEY_RELATIVE)
                        .doOnSuccess(resp -> {
                            logger.info(S3_HEALTH_CHECK_SUCCESSFUL);
                            promise.complete(PING_RESP);
                        })
                        .doOnError(promise::fail)
                        .subscribeOn(Schedulers.io())
                        .subscribe();
            } else {
                promise.fail(S3_CLIENT_NOT_INITIALIZED);
            }
        }).onFailure(promise::fail);
    }
}
