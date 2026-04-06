package com.tracelink.dnp.sdk.context.observe.js;

import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.sdk.context.observe.BusinessMetricClientBase;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsVoid;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;
import java.util.Objects;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;

@JsClass(displayName = "BusinessMetricClient")
public class BusinessMetricClientJs extends BusinessMetricClientBase {

    private final PolyglotInterop interop;

    /**
     * Construct BusinessMetricClientJs.
     *
     * @param client  - Delegate business metric client
     * @param interop - Polyglot interop
     */
    public BusinessMetricClientJs(BusinessMetricClientBase client, PolyglotInterop interop) {
        super(client.getModuleContext(), client.getHeaders(), client.getTokenClient(), client.getMessageClient());
        this.interop = interop;
    }

    /**
     * Emit a business metric.
     *
     * @param metric - Metric to emit
     * @return A Completable that completes when the metric has been sent.
     */
    @JsFunction(description = "Emit a business metric.",
            parameters = {
                    @JsParameter(type = GenericTLObject.class,
                            name = "metric",
                            description = "Metric to emit")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value emitMetric(TLJsonObject metric) {
        return emitMetrics(List.of(metric));
    }

    /**
     * Emit business metrics.
     *
     * @param metrics - Metrics to emit
     * @return A Completable that completes when all metrics have been sent.
     */
    @JsFunction(description = "Emit business metrics.",
            parameters = {
                    @JsParameter(type = GenericTLObject.class,
                            name = "metrics",
                            isArray = true,
                            description = "Metrics to emit")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = Void.class))
    @HostAccess.Export
    public Value emitMetrics(List<TLJsonObject> metrics) {
        Objects.requireNonNull(metrics, "metrics cannot be null");

        var result = sendMetrics(metrics, utcNow());
        return interop.toAsyncEmpty(result);
    }
}
