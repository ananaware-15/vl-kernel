package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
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
    public static final String FAILED_TO_GET_DNP_CONTEXT = "Failed to get dnp context";
    public static final String ACQUIRED_S3_CLIENT_FOR_HEALTH_CHECK = "Acquired S3 client for health check";
    public static final String S3_HEALTH_CHECK_SUCCESSFUL = "S3HealthCheck successful {}";
    public static final String S3_CLIENT_NOT_INITIALIZED = "S3 client not initialized";

    private final CountDownLatch initLatch = new CountDownLatch(1);
    private S3ClientRx s3ClientRx;

    /**
     * Constructor for S3 health check.
     *
     * @param vertx              : Vertx instance
     * @param logger             : Context logger
     * @param dnpContextRxSingle : Dnp rx context
     */
    public S3HealthCheck(Vertx vertx, ContextLogger logger, Single<DnpContextRx> dnpContextRxSingle) {
        super(new HealthCheckConfigs<>()
                .withName(NAME)
                .withVertx(vertx.getDelegate())
                .withMillisecondsFrequency(60000L)
                .withLogger(logger));

        if (Objects.nonNull(dnpContextRxSingle)) {
            dnpContextRxSingle
                    .doOnSuccess(dnpContextRx -> this.setS3ClientRx(dnpContextRx.worldview().s3()))
                    .doOnError(ex -> logger.error(FAILED_TO_GET_DNP_CONTEXT, ex))
                    .subscribeOn(Schedulers.io())
                    .subscribe();
        } else {
            logger.warn(DNP_CONTEXT_RX_SINGLE_IS_NOT_INITIALIZED);
        }
    }

    /**
     * Setter for {@link S3ClientRx}
     *
     * @param s3ClientRx : S3 rx client
     */
    private void setS3ClientRx(S3ClientRx s3ClientRx) {
        this.s3ClientRx = s3ClientRx;
        logger.info(ACQUIRED_S3_CLIENT_FOR_HEALTH_CHECK);
        initLatch.countDown();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected Handler<Promise<String>> getCheckCommand() {
        return promise -> Try.run(() -> {
            if (initLatch.await(5, TimeUnit.SECONDS) && Objects.nonNull(s3ClientRx)) {
                s3ClientRx.doesObjectExist(S3TypeEnum.DYNAMIC, KEY_RELATIVE)
                        .doOnSuccess(resp -> logger.info(S3_HEALTH_CHECK_SUCCESSFUL, resp))
                        .doOnSuccess(resp -> promise.complete(PING_RESP))
                        .doOnError(promise::fail)
                        .subscribeOn(Schedulers.io())
                        .subscribe();
            } else {
                promise.fail(S3_CLIENT_NOT_INITIALIZED);
            }
        }).onFailure(promise::fail);
    }
}
