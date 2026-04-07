package com.tracelink.dnp.sdk.context.observe;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.observe.BusinessMetricClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import io.reactivex.Completable;
import io.reactivex.Observable;

import java.util.List;
import java.util.Objects;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;

public class BusinessMetricClientImpl extends BusinessMetricClientBase implements BusinessMetricClient {

    /**
     * Construct BusinessMetricClientImpl.
     *
     * @param logger        - Context logger
     * @param moduleContext - Module context
     * @param headers       - Internal request headers
     * @param tokenClient   - Authz token client
     * @param messageClient - Message client
     */
    BusinessMetricClientImpl(ContextLogger logger,
                             ModuleContext moduleContext,
                             HeadersInternalRequestHeaderV2 headers,
                             TLAuthzTokenClient tokenClient,
                             MessageClientRx messageClient) {
        super(logger, moduleContext, headers, tokenClient, messageClient);
    }

    /**
     * Construct BusinessMetricClientImpl.
     *
     * @param logger        - Context logger
     * @param moduleContext - Module context
     * @param headers       - Internal request headers
     * @param tokenClient   - Authz token client
     * @param messageClient - Message client
     * @param schemaManager - Json schema manager
     */
    BusinessMetricClientImpl(ContextLogger logger,
                             ModuleContext moduleContext,
                             HeadersInternalRequestHeaderV2 headers,
                             TLAuthzTokenClient tokenClient,
                             MessageClientRx messageClient,
                             JsonSchemaManager schemaManager) {
        super(logger, moduleContext, headers, tokenClient, messageClient, schemaManager);
    }

    /**
     * Emit a business metric.
     *
     * @param metric - Metric to emit
     * @return A Completable that completes when the metric has been sent.
     */
    @Override
    public Completable emitMetric(TLObject metric) {
        return emitMetrics(List.of(metric));
    }

    /**
     * Emit business metrics.
     *
     * @param metrics - Metrics to emit
     * @return A Completable that completes when all metrics have been sent.
     */
    @Override
    public Completable emitMetrics(List<? extends TLObject> metrics) {
        Objects.requireNonNull(metrics, "metrics cannot be null");

        return Observable.fromIterable(metrics)
                .flatMapSingle(metric -> TLJsonObject.tlMapFrom(metric).toSingle())
                .toList()
                .flatMapCompletable(objs -> sendMetrics(objs, utcNow()));
    }
}
