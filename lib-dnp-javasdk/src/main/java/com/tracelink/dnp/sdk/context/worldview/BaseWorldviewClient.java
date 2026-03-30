package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public abstract class BaseWorldviewClient {

    public static final String OWNER_ID = "ownerId";
    public static final String CONTEXTUAL_OWNER_ID = "contextualOwnerId";
    public static final String PARTNER_NETWORK_NODE_ID = "fkPartnerNetworkNodeId";
    public static final String PARTNER_NETWORK_NODE_IDS = "fkPartnerNetworkNodeIds";
    public static final String PROCESS_NETWORK_ID = "fkProcessNetworkId";
    public static final String OBJECT_TYPE = "objectType";
    public static final String SCHEMA_ID = "schemaId";
    public static final String SUBTYPE = "subType";
    public static final String SOLUTION_ID = "SOLUTION_ID";
    public static final String QUERY_ALL_REGEX = "\\*";
    public static final String NULL_VALUE_REGEX = "^[\"\\s]*(null){1}[\"\\s]*$";
    public static final String SCHEMA_IDS = "schemaIds";
    public static final String ID = "id";
    public static final String TIEBREAKER_ID = "tiebreakerId";
    public static final String VECTORS = "*_vectors";
    public static final String VECTORS_ARRAY = "*_vectors_array";
    public static final String VECTORS_SUFFIX = "_vectors";
    public static final String VECTORS_ARRAY_SUFFIX = "_vectors_array";
    public static final String VECTOR_SUFFIX = "_vector";
    public static final String COMPLEX_RFT_PROPERTIES_PATTERN = "*TracelinkComplexRFTDataProperties";
    public static final String EXTRACTED_TERMS = "*.documentDetails.extractedTerms";
    public static final String SCHEMA_VERSION = "schemaVersion";
    public static final String APP_NAME = "appName";
    public static final String CUSTOM_ATTRIBUTE_PREFIX = "ext_";
    public static final String DATASPACE = "dataspace";
    public static final String DATA_NODE = "data";
    public static final String DATA_VERSION = "dataVersion";
    public static final String PROPERTIES_NODE = "properties";
    public static final String CREATED_BY_USER_ID = "createdByUserId";
    public static final String LAST_UPDATED_BY_USER_ID = "lastUpdatedByUserId";
    public static final String CREATED_BY_AGENT_ID = "createdByAgentId";
    public static final String LAST_UPDATED_BY_AGENT_ID = "lastUpdatedByAgentId";
    public static final String CREATION_DATE_TIME = "creationDateTime";
    public static final String LAST_UPDATED_DATE_TIME = "lastUpdatedDateTime";
    public static final String TRANSACTION_DETAILS = "transactionDetails";
    public static final String CURRENT_BASE_STATE = "currentBaseState";
    public static final String CURRENT_SUB_STATE = "currentSubState";
    public static final String CURRENT_STATE = "currentState";
    public static final String CACHE_ENTRY_CREATION_DATE_TIME = "cacheEntryCreationDateTime";
    public static final String POD_NAME = "podName";

    public static final String AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG =
            "Operation can't be performed on the restricted folder for : ";

    public static final List<String> INTERNALLY_POPULATED_METADATA_FIELDS = List.of(
            OWNER_ID, CONTEXTUAL_OWNER_ID, PARTNER_NETWORK_NODE_ID, PARTNER_NETWORK_NODE_IDS,
            PROCESS_NETWORK_ID, CREATED_BY_USER_ID, LAST_UPDATED_BY_USER_ID, CREATED_BY_AGENT_ID,
            LAST_UPDATED_BY_AGENT_ID, CREATION_DATE_TIME, LAST_UPDATED_DATE_TIME, CURRENT_STATE);

    protected final DnpHeaderData dnpHeaderData;
    protected final String dataspace;
    protected final String application;
    protected String ownerId;
    protected String contextualOwner;
    protected final String processNetworkId;
    protected final ContextLogger contextLogger;
    protected final ClientSchemaManager clientSchemaManager;
    protected final WvAccessControls wvAccessControls;
    protected final WorldviewMetricRegistry worldviewMetricRegistry;
    protected final SolutionClient solutionClient;
    protected final RedisClient redisClient;
    protected final TLCustomizationCache tlCustomizationCache;
    protected final TLROTSchemaInfoCache tlrotSchemaInfoCache;
    protected final TLAuthzTokenClient tokenClient;
    protected final EventClientRx eventClientRx;

    protected BaseWorldviewClient(
            ContextLogger contextLogger,
            DnpHeaderData dnpHeaderData,
            ClientSchemaManager clientSchemaManager,
            WvAccessControls wvAccessControls,
            WorldviewMetricRegistry worldviewMetricRegistry,
            RedisClient redisClient,
            SolutionClient solutionClient) {
        this(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, solutionClient, null);
    }

    protected BaseWorldviewClient(
            ContextLogger contextLogger,
            DnpHeaderData dnpHeaderData,
            ClientSchemaManager clientSchemaManager,
            WvAccessControls wvAccessControls,
            WorldviewMetricRegistry worldviewMetricRegistry,
            RedisClient redisClient,
            SolutionClient solutionClient,
            EventClientRx eventClientRx) {
        this.dnpHeaderData = dnpHeaderData;
        this.ownerId = dnpHeaderData.getOwnerId();
        this.dataspace = dnpHeaderData.getDataSpace();
        this.processNetworkId = dnpHeaderData.getProcessNetworkId();
        this.contextualOwner = dnpHeaderData.getContextualOwner();
        this.application = dnpHeaderData.getAppName();
        this.contextLogger = contextLogger;
        this.clientSchemaManager = clientSchemaManager;
        this.wvAccessControls = wvAccessControls;
        this.worldviewMetricRegistry = worldviewMetricRegistry;
        this.redisClient = redisClient;
        this.eventClientRx = eventClientRx;
        this.tlCustomizationCache = new TLCustomizationCache(eventClientRx, clientSchemaManager);
        this.tlrotSchemaInfoCache = new TLROTSchemaInfoCache(contextLogger);
        this.solutionClient = solutionClient;
        this.tokenClient = wvAccessControls.getTokenClient();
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
     * @return Maybe T
     */
    protected <T> Maybe<T> wrapInMetricsMaybeWithSize(Maybe<T> action, WorldviewMetricsEnum metric) {
        return Maybe.fromCallable(Timer::start)
                .flatMap(sample ->
                        action.doOnEvent((val, ex) -> {
                            recordCounterMetricData(metric, ex);
                            recordTimerMetricData(metric, sample, ex);
                            if (val instanceof String) {
                                long bytes = ((String) val).getBytes().length;
                                recordBytesMetricData(metric, bytes, ex);
                            }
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
     * @param <T>    Generic type T
     * @return Single T
     */
    protected <T> Single<T> wrapInMetricsSingleWithSize(Single<T> action, WorldviewMetricsEnum metric) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample ->
                        action.doOnEvent((val, ex) -> {
                            recordCounterMetricData(metric, ex);
                            recordTimerMetricData(metric, sample, ex);
                            if (val instanceof Map) {
                                Map<?, ?> map = (Map<?, ?>) val;
                                long bytes = 0;
                                for (Object v : map.values()) {
                                    if (v instanceof String) {
                                        bytes += ((String) v).getBytes().length;
                                    }
                                }
                                recordBytesMetricData(metric, bytes, ex);
                            }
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
    protected <T> Single<T> wrapInMetricsSingleWithSizeAndExpiration(Single<T> action, WorldviewMetricsEnum metric,
                                                                     int expirationSeconds, long bytes) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample ->
                        action.doOnEvent((val, ex) -> {
                            recordCounterMetricData(metric, ex);
                            recordTimerMetricData(metric, sample, ex);
                            recordExpirationMetricData(metric, expirationSeconds, ex);
                            recordBytesMetricData(metric, bytes, ex);
                        })).observeOn(Schedulers.io());
    }

    protected <T> Flowable<T> wrapInMetricsFlowable(Flowable<T> action, WorldviewMetricsEnum metric) {
        return Flowable.fromCallable(Timer::start)
                .flatMap(sample -> {
                    AtomicReference<Throwable> errorRef = new AtomicReference<>();
                    return action
                            .doOnError(errorRef::set)
                            .doFinally(() -> {
                                Throwable ex = errorRef.get();
                                recordCounterMetricData(metric, ex);
                                recordTimerMetricData(metric, sample, ex);
                            });
                })
                .observeOn(Schedulers.io());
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
    protected void recordCounterMetricData(WorldviewMetricsEnum metricEnum, Throwable ex) throws WvClientException {
        worldviewMetricRegistry.getCounter(metricEnum).increment(1);

        // record success and failure metrics
        if (ex == null) {
            // success
            worldviewMetricRegistry.getSuccessCounter(metricEnum).increment(1);
        } else {
            // failure
            worldviewMetricRegistry.getFailureCounter(metricEnum, ex).increment(1);
        }
    }

    /**
     * method to record byte metrics data
     *
     * @param metricEnum metricEnum
     * @param bytes        size in bytes
     */
    protected void recordBytesMetricData(WorldviewMetricsEnum metricEnum, long bytes, Throwable ex)
            throws WvClientException {
        if (ex == null) {
            // success
            worldviewMetricRegistry.getByteCounter(metricEnum).increment(bytes);
        }
    }

    /**
     * method to record byte metrics data
     *
     * @param metricEnum metricEnum
     * @param expirationSeconds    expiration time in seconds
     */
    protected void recordExpirationMetricData(WorldviewMetricsEnum metricEnum, int expirationSeconds, Throwable ex)
            throws WvClientException {
        if (ex == null) {
            // success
            worldviewMetricRegistry.getExpirationSecondsCounter(metricEnum).increment(expirationSeconds);
        }
    }

    /**
     * method to record timer metrics data
     *
     * @param metricEnum metricEnum
     * @param sample     timer sample
     * @param ex         exception
     */
    protected void recordTimerMetricData(WorldviewMetricsEnum metricEnum, Timer.Sample sample, Throwable ex)
            throws WvClientException {
        long time = sample.stop(worldviewMetricRegistry.getTimer(metricEnum));

        // record success and failure metrics
        if (ex == null) {
            // success
            worldviewMetricRegistry.getSuccessTimer(metricEnum).record(time, TimeUnit.NANOSECONDS);
        } else {
            // failure
            worldviewMetricRegistry.getFailureTimer(metricEnum, ex).record(time, TimeUnit.NANOSECONDS);
        }
    }

    /**
     * No-ops customization
     *
     * @param solutionId solutionId
     * @param schemaId   schemaId
     * @return Customization
     */
    protected Single<TLCustomizationCache.Customization> getNoOpsLatestCustomizationFromRedis(
            String solutionId, String schemaId) {
        return Single.just(new TLCustomizationCache.Customization());
    }

    /**
     * Get latest customizations from redis
     *
     * @param solutionId solutionId
     * @param schemaId   schemaId
     * @return Customization
     * @throws WvClientException in case of redis client is null
     */
    protected Single<Optional<TLCustomizationCache.Customization>> getLatestCustomizationFromRedis(
            String solutionId, String schemaId, EventClientRx eventClientRx, String subType)
            throws WvClientException {
        if (redisClient == null) {
            return Single.error(new WvClientException("RedisClient passed to worldview client is null"));
        }
        // TODO: Setting it to null when fetching customization from Redis for now, we will need to change this
        //  when subType support for s3 is added in the future
        List<Pair<String, String>> schemaIdsAndSubTypes = List.of(Pair.of(schemaId, subType));
        return redisClient.init().flatMap(tlRedisClient ->
                tlCustomizationCache.getCustomizationFromRedisWithSubType(solutionId, schemaIdsAndSubTypes,
                        tlRedisClient, contextLogger, false)
                        .map(customizationMap -> {
                            if (customizationMap.size() == 0) {
                                contextLogger.debug(
                                        String.format("Redis did not return any customization for solutionId: %s "
                                                + "and schemaIds and subTypes: %s", solutionId, schemaIdsAndSubTypes));
                            } else {
                                clientSchemaManager.loadSchema(customizationMap.values().stream()
                                        .filter(customization -> !customization.isBaseSchema())
                                        .map(TLCustomizationCache.Customization::getSchemaRegistryInfo)
                                        .collect(Collectors.toList()));
                            }
                            return Optional.ofNullable(customizationMap.get(Triple.of(solutionId, schemaId, subType)));
                        })
                        .doOnError(ex -> contextLogger.error(
                                "Unable to fetch customization from Redis for solutionId: " + solutionId
                                        + " and schemaIds and subTypes: " + schemaIdsAndSubTypes, ex)));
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

    /**
     * Get userId from tokenClient
     *
     * @return userId
     */
    protected String getUserId() {
        return tokenClient.getUserId();
    }

    /**
     * Get agentId from tokenClient
     *
     * @return agentId
     */
    protected String getAgentId() {
        return tokenClient.getAgentId();
    }

    /**
     * Retrieves the solution ID with a fallback mechanism to handle failures gracefully.
     * This method attempts to get the solution ID using the getSolutionId() method, and if
     * that fails, it logs the error and returns an empty string as a fallback value.
     *
     * @return the solution ID if successfully retrieved, or an empty string if retrieval fails
     */
    protected String getSolutionIdWithFallback() {
        return Try.of(this::getSolutionId)
                .onFailure(ex -> contextLogger.error("Failed to retrieve solution ID: " + ex.getMessage(), ex))
                .getOrElseGet(throwable -> "");
    }

}
