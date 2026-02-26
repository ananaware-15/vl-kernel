package com.tracelink.dnp.sdk.context.observe;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.observe.BusinessMetricClient;
import com.tracelink.dnp.api.context.observe.BusinessMetricNameValue;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsTimeUnit;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@JsClass(displayName = "BusinessMetricClient")
public class BusinessMetricClientImpl implements BusinessMetricClient {

    private final HeadersInternalRequestHeaderV2 headers;
    private final MessageClientRx messageClient;

    BusinessMetricClientImpl(HeadersInternalRequestHeaderV2 headers, MessageClientRx messageClient) {
        this.headers = headers;
        this.messageClient = messageClient;
    }

    /**
     * Add an amount to a counter metric.
     *
     * @param metricName - Metric name
     * @param count      - Amount to add
     */
    @Override
    public void counter(String metricName, long count) {
        counter(metricName, count, Maps.newHashMap());
    }

    /**
     * Add an amount to a counter metric.
     *
     * @param metricName - Metric name
     * @param count      - Amount to add
     * @param tags       - Additional tags to include with the metric
     */
    @Override
    public void counter(String metricName, long count, Map<String, String> tags) {
        // TODO
    }

    /**
     * Bulk add amounts to a number of counters.
     *
     * @param nameValues - List of metrics and amounts to add
     */
    @Override
    public void counter(List<BusinessMetricNameValue> nameValues) {
        counter(nameValues, Maps.newHashMap());
    }

    /**
     * Bulk add amounts to a number of counters.
     *
     * @param nameValues - List of metrics and amounts to add
     * @param tags       - Additional tags to include with the metrics
     */
    @Override
    public void counter(List<BusinessMetricNameValue> nameValues, Map<String, String> tags) {
        // TODO
    }

    @JsFunction(description = "Add an amount to a counter metric.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "metricName",
                            description = "Metric name"),
                    @JsParameter(type = Long.class,
                            name = "count",
                            description = "Amount to add"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Additional tags to include with the metric")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void counter(String metricName, long count, TLJsonObject tags) {
        counter(metricName, count, tlJsonObjectToMap(tags));
    }

    @JsFunction(description = "Bulk add amounts to a number of counters.",
            parameters = {
                    @JsParameter(type = JsBusinessMetricNameValue.class,
                            name = "nameValues",
                            isArray = true,
                            description = "List of metrics and amounts to add"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Additional tags to include with the metric")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void counter(List<TLJsonObject> nameValues, TLJsonObject tags) {
        counter(tlListToMetrics(nameValues), tlJsonObjectToMap(tags));
    }

    /**
     * Add a number of milliseconds to a timer metric.
     *
     * @param metricName   - Metric name
     * @param milliseconds - Number of milliseconds to add
     */
    @Override
    public void timer(String metricName, long milliseconds) {
        timer(metricName, milliseconds, Maps.newHashMap());
    }

    /**
     * Add a number of milliseconds to a timer metric.
     *
     * @param metricName   - Metric name
     * @param milliseconds - Number of milliseconds to add
     * @param tags         - Additional tags to include with the metric
     */
    @Override
    public void timer(String metricName, long milliseconds, Map<String, String> tags) {
        // TODO
    }

    /**
     * Bulk add durations to a number of timers.
     *
     * @param nameValues - List of metrics and durations to add
     */
    @Override
    public void timer(List<BusinessMetricNameValue> nameValues) {
        timer(nameValues, Maps.newHashMap());
    }

    /**
     * Bulk add durations to a number of timers.
     *
     * @param nameValues - List of metrics and durations to add
     * @param tags       - Additional tags to include with the metrics
     */
    @Override
    public void timer(List<BusinessMetricNameValue> nameValues, Map<String, String> tags) {
        // TODO
    }

    /**
     * Add a number of milliseconds to a timer metric.
     *
     * @param metricName   - Metric name
     * @param milliseconds - Number of milliseconds to add
     * @param tags         - Additional tags to include with the metric
     */
    @JsFunction(description = "Add a number of milliseconds to a timer metric.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "metricName",
                            description = "Metric name"),
                    @JsParameter(type = Long.class,
                            name = "milliseconds",
                            description = "Number of milliseconds to add"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Additional tags to include with the metric")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void timer(String metricName, long milliseconds, TLJsonObject tags) {
        timer(metricName, milliseconds, tlJsonObjectToMap(tags));
    }

    @JsFunction(description = "Bulk add durations to a number of timers.",
            parameters = {
                    @JsParameter(type = JsBusinessMetricNameValue.class,
                            name = "nameValues",
                            isArray = true,
                            description = "List of metrics and durations to add"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Additional tags to include with the metric")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void timer(List<TLJsonObject> nameValues, TLJsonObject tags) {
        timer(tlListToMetrics(nameValues), tlJsonObjectToMap(tags));
    }

    /**
     * Add a duration to a timer metric.
     *
     * @param metricName - Metric name
     * @param amount     - Amount to add
     * @param unit       - Time unit of {@code amount}
     */
    @Override
    public void timer(String metricName, long amount, TimeUnit unit) {
        timer(metricName, unit.toMillis(amount));
    }

    /**
     * Add a duration to a timer metric.
     *
     * @param metricName - Metric name
     * @param amount     - Amount to add
     * @param unit       - Time unit of {@code amount}
     * @param tags       - Additional tags to include with the metric
     */
    @Override
    public void timer(String metricName, long amount, TimeUnit unit, Map<String, String> tags) {
        timer(metricName, unit.toMillis(amount), tags);
    }

    @JsFunction(description = "Add a duration to a timer metric.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "metricName",
                            description = "Metric name"),
                    @JsParameter(type = Long.class,
                            name = "amount",
                            description = "Amount to add"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "unit",
                            description = "Time unit of amount"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Additional tags to include with the metric")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void timer(String metricName, long amount, String unit, TLJsonObject tags) {
        timer(metricName, amount, JsTimeUnit.convert(unit), tlJsonObjectToMap(tags));
    }

    private static Map<String, String> tlJsonObjectToMap(TLJsonObject tags) {
        return Optional.ofNullable(tags)
                .map(TLJsonObject::getMap)
                .orElseGet(Maps::newHashMap)
                .entrySet()
                .stream()
                .filter(entry -> StringUtils.isNotEmpty(entry.getKey()))
                .filter(entry -> Objects.nonNull(entry.getValue()))
                .map(entry -> Pair.of(entry.getKey(), entry.getValue().toString()))
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
    }

    private static List<BusinessMetricNameValue> tlListToMetrics(List<TLJsonObject> metrics) {
        return metrics.stream()
                .map(BusinessMetricClientImpl::tlJsonObjectToMetric)
                .collect(Collectors.toList());
    }

    private static BusinessMetricNameValue tlJsonObjectToMetric(TLJsonObject metric) {
        return metric.mapTo(BusinessMetricNameValue.class)
                .getOrElseGet(ex -> new BusinessMetricNameValue()
                        .withName(metric.getString("name"))
                        .withValue(metric.getLong("value")));
    }
}
