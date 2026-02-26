package com.tracelink.dnp.sdk.context.observe;

import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;

/**
 * Only used for JavaScript documentation.
 */
@SuppressWarnings("unused")
@JsClass(displayName = "BusinessMetricNameValue")
class JsBusinessMetricNameValue {

    @JsProperty(type = String.class, name = "name", description = "Metric name")
    public String name;

    @JsProperty(type = Number.class, name = "value", description = "Metric value")
    public long value;
}
