package io.vertx.tracing.opentelemetry;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import io.opentelemetry.context.propagation.TextMapGetter;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class TLInternalRequestHeadersPropagatorGetter implements TextMapGetter<HeadersInternalRequestHeaderV2> {

    private static final String TRACE_PARENT_KEY = "traceparent";
    private static final String TRACE_STATE_KEY = "tracestate";

    @Override
    public Iterable<String> keys(final HeadersInternalRequestHeaderV2 carrier) {
        Set<String> keys = new HashSet<>();
        keys.add(TRACE_PARENT_KEY);
        keys.add(TRACE_STATE_KEY);
        return keys;
    }

    @Override
    public String get(final HeadersInternalRequestHeaderV2 carrier, final String key) {
        if (carrier == null) {
            return null;
        } else if (TRACE_PARENT_KEY.equals(key)) {
            return carrier.getTraceId(); // TODO replace with new traceparent field
        } else if (TRACE_STATE_KEY.equals(key)) {
            return carrier.getSpanId(); // TODO replace with new tracestate field
        }
        return null;
    }
}
