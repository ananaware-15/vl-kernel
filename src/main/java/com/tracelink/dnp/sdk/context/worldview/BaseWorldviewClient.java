package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wvcache.rx.impl.MemCacheKey;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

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

    protected BaseWorldviewClient(
            ContextLogger contextLogger,
            DnpHeaderData dnpHeaderData,
            SchemaValidator schemaValidator,
            WvAccessControls wvAccessControls,
            WorldviewMetricRegistry worldviewMetricRegistry) {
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
        return Maybe.fromCallable(io.micrometer.core.instrument.Timer::start)
                .flatMap(sample ->
                        action.doOnEvent((val, ex) -> {
                            sample.stop(worldviewMetricRegistry.getTimer(metric).get());
                            worldviewMetricRegistry.getCounter(metric).get().increment();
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
    protected <T> Single<T> wrapInMetricsSingle(Single<T> action, WorldviewMetricsEnum metric, String cacheKey) {
        return Single.fromCallable(io.micrometer.core.instrument.Timer::start)
                .flatMap(sample ->
                        action.doOnEvent((val, ex) -> {
                            sample.stop(worldviewMetricRegistry.getTimer(metric).get());
                            worldviewMetricRegistry.getCounter(metric).get().increment();
                            if (cacheKey != null && cacheKey.length() > MemCacheKey.MAX_KEY_STRING_LEN) {
                                worldviewMetricRegistry.getCounter(S3MetricsEnum.PUT_MODELED_OBJECT_LONG_KEY)
                                        .get().increment();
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
        return  wrapInMetricsSingle(action, metric, null);
    }

    /**
     * Wrapper to wrap the result of the APIs in their respective metrics
     *
     * @param action action
     * @param metric metric
     * @return Completable
     */
    protected Completable wrapInMetricsCompletable(Completable action, WorldviewMetricsEnum metric) {
        return Single.fromCallable(io.micrometer.core.instrument.Timer::start)
                .flatMapCompletable(sample ->
                        action.doOnEvent(ex -> {
                            sample.stop(worldviewMetricRegistry.getTimer(metric).get());
                            worldviewMetricRegistry.getCounter(metric).get().increment();
                        })).observeOn(Schedulers.io());
    }
}
