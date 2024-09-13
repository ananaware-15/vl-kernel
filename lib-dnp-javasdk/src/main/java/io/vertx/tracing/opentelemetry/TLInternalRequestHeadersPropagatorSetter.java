package io.vertx.tracing.opentelemetry;

import io.opentelemetry.context.propagation.TextMapSetter;

import java.util.function.BiConsumer;

public class TLInternalRequestHeadersPropagatorSetter implements TextMapSetter<BiConsumer<String, String>> {

    @Override
    public void set(final BiConsumer<String, String> carrier, final String key, final String value) {
        if (carrier == null) {
            return;
        }
        carrier.accept(key, value);
    }
}
