package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public abstract class BaseWorldviewClient {

    public static final String OWNER_ID = "ownerId";
    public static final String CONTEXTUAL_OWNER_ID = "contextualOwnerId";
    public static final String PARTNER_NETWORK_NODE_ID = "fkPartnerNetworkNodeId";
    public static final String PROCESS_NETWORK_ID = "fkProcessNetworkId";
    public static final String OBJECT_TYPE = "objectType";
    public static final String SCHEMA_ID = "schemaId";
    public static final String ID = "id";
    public static final String TIEBREAKER_ID = "tiebreakerId";
    public static final String SCHEMA_VERSION = "schemaVersion";
    public static final String APP_NAME = "appName";
    public static final String DATASPACE = "dataspace";
    public static final String DATA_NODE = "data";
    public static final String PROPERTIES_NODE = "properties";

    protected final DnpHeaderData dnpHeaderData;
    protected final String dataspace;
    protected final String application;
    protected final String ownerId;
    protected final String processNetworkId;
    protected final String contextualOwner;
    protected final ContextLogger contextLogger;
    protected final SchemaValidator schemaValidator;
    protected final WvAccessControls wvAccessControls;
    protected final WorldviewMetricRegistry worldviewMetricRegistry;
    protected final SolutionClient solutionClient;
    protected final RedisClient redisClient;
    protected final TLCustomizationCache tlCustomizationCache;

    protected BaseWorldviewClient(
            ContextLogger contextLogger,
            DnpHeaderData dnpHeaderData,
            SchemaValidator schemaValidator,
            WvAccessControls wvAccessControls,
            WorldviewMetricRegistry worldviewMetricRegistry,
            RedisClient redisClient,
            SolutionClient solutionClient) {
        this.dnpHeaderData = dnpHeaderData;
        this.ownerId = dnpHeaderData.getOwnerId();
        this.dataspace = dnpHeaderData.getDataSpace();
        this.processNetworkId = dnpHeaderData.getProcessNetworkId();
        this.contextualOwner = dnpHeaderData.getContextualOwner();
        this.application = dnpHeaderData.getAppName();
        this.contextLogger = contextLogger;
        this.schemaValidator = schemaValidator;
        this.wvAccessControls = wvAccessControls;
        this.worldviewMetricRegistry = worldviewMetricRegistry;
        this.redisClient = redisClient;
        this.tlCustomizationCache = new TLCustomizationCache(schemaValidator);
        this.solutionClient = solutionClient;
    }

    /**
     * Wrapper to wrap the result of the APIs in their respective metrics
     *
     * @param action action
     * @param metric metric
     * @param <T>    Generic type T
     * @return Maybe T
     */
    protected <T> Maybe<T> wrapInMetricsMaybe(Maybe<T> action, WorldviewMetricsEnum metric) {
        return Maybe.fromCallable(Timer::start)
                .flatMap(sample ->
                        action.doOnEvent((val, ex) -> {
                            recordCounterMetricData(metric, ex);
                            recordTimerMetricData(metric, sample, ex);
                        })).observeOn(Schedulers.io());
    }

    /**
     * Wrapper to wrap the result of the APIs in their respective metrics
     *
     * @param action action
     * @param metric metric
     * @param <T>    Generic type T
     * @return Single T
     */
    protected <T> Single<T> wrapInMetricsSingle(Single<T> action, WorldviewMetricsEnum metric) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample ->
                        action.doOnEvent((val, ex) -> {
                            recordCounterMetricData(metric, ex);
                            recordTimerMetricData(metric, sample, ex);
                        })).observeOn(Schedulers.io());
    }

    /**
     * Wrapper to wrap the result of the APIs in their respective metrics
     *
     * @param action action
     * @param metric metric
     * @return Completable
     */
    protected Completable wrapInMetricsCompletable(Completable action, WorldviewMetricsEnum metric) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample ->
                        action.doOnEvent(ex -> {
                            recordCounterMetricData(metric, ex);
                            recordTimerMetricData(metric, sample, ex);
                        })).observeOn(Schedulers.io());
    }

    /**
     * method to record counter metrics data
     *
     * @param metricEnum metricEnum
     * @param ex         exception
     */
    protected void recordCounterMetricData(WorldviewMetricsEnum metricEnum, Throwable ex) {
        worldviewMetricRegistry.getCounter(metricEnum).get().increment(1);

        // record success and failure metrics
        S3MetricsEnum.GET_MODELED_OBJECT.getSuccessEnum();
        WorldviewMetricsEnum successEnum = metricEnum.getSuccessEnum();
        WorldviewMetricsEnum failureEnum = metricEnum.getFailureEnum();
        if (ex == null) {
            // success
            if (Objects.nonNull(successEnum)) {
                worldviewMetricRegistry.getCounter(successEnum).get().increment(1);
                contextLogger.info("recordCounterMetricData: success enum for " + metricEnum + " is " + successEnum);
            } else {
                contextLogger.error("recordCounterMetricData: success enum for " + metricEnum + " is null");
            }
        } else {
            // failure
            if (Objects.nonNull(failureEnum)) {
                worldviewMetricRegistry.getCounter(failureEnum).get().increment(1);
                contextLogger.info("recordCounterMetricData: failure enum for " + metricEnum + " is " + failureEnum);
            } else {
                contextLogger.error("recordCounterMetricData: failure enum for " + metricEnum + " is null");
            }
        }
    }

    /**
     * method to record timer metrics data
     *
     * @param metricEnum metricEnum
     * @param sample     timer sample
     * @param ex         exception
     */
    protected void recordTimerMetricData(WorldviewMetricsEnum metricEnum, Timer.Sample sample, Throwable ex) {
        long time = sample.stop(worldviewMetricRegistry.getTimer(metricEnum).get());
        worldviewMetricRegistry.getTimer(metricEnum).get().record(time, TimeUnit.NANOSECONDS);

        // record success and failure metrics
        WorldviewMetricsEnum successEnum = metricEnum.getSuccessEnum();
        WorldviewMetricsEnum failureEnum = metricEnum.getFailureEnum();
        if (ex == null) {
            // success
            if (Objects.nonNull(successEnum)) {
                worldviewMetricRegistry.getTimer(successEnum).get().record(time, TimeUnit.NANOSECONDS);
                contextLogger.info("recordTimerMetricData: success enum for " + metricEnum + " is " + successEnum);
            } else {
                contextLogger.error("recordTimerMetricData: success enum for " + metricEnum + " is null");
            }
        } else {
            // failure
            if (Objects.nonNull(failureEnum)) {
                worldviewMetricRegistry.getTimer(failureEnum).get().record(time, TimeUnit.NANOSECONDS);
                contextLogger.info("recordTimerMetricData: failure enum for " + metricEnum + " is " + failureEnum);
            } else {
                contextLogger.error("recordTimerMetricData: failure enum for " + metricEnum + " is null");
            }
        }
    }


    /**
     * Get latest customizations from redis
     *
     * @param solutionId solutionId
     * @param schemaId   schemaId
     * @return Customization
     * @throws WvClientException in case of redis client is null
     */
    protected Single<TLCustomizationCache.Customization> getLatestCustomizationFromRedis(
            String solutionId, String schemaId)
            throws WvClientException {
        if (redisClient == null) {
            return Single.error(new WvClientException("RedisClient passed to worldview client is null"));
        }
        Set<String> schemaIds = Stream.of(schemaId).collect(Collectors.toSet());
        return redisClient.init().flatMap(tlRedisClient ->
                tlCustomizationCache.getCustomizationFromRedis(solutionId, schemaIds, tlRedisClient, contextLogger)
                        .map(resPair -> {
                            if (resPair.getLeft().size() == 0) {
                                throw new InternalServerErrorException(
                                        String.format("Redis did not return any customization for solutionId: %s "
                                                + "and schemaIds: %s", solutionId, schemaIds));
                            }
                            return resPair.getLeft().get(Pair.of(solutionId, schemaId));
                        })
                        .doOnError(ex -> contextLogger.error(
                                "Unable to fetch customization from Redis for solutionId: " + solutionId
                                        + " and schemaIds: " + schemaIds, ex)));
    }

    /**
     * Get solutionId from solutionClient
     *
     * @return solutionId
     * @throws WvClientException if solutionClient is null
     */
    protected String getSolutionId() throws WvClientException {
        if (solutionClient == null) {
            throw new WvClientException("SolutionClient passed to worldview client is null");
        }
        return solutionClient.id();
    }

}
