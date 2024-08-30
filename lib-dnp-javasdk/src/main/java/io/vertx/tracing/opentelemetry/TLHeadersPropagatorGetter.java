package io.vertx.tracing.opentelemetry;

import io.opentelemetry.context.propagation.TextMapGetter;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class TLHeadersPropagatorGetter implements TextMapGetter<Iterable<Map.Entry<String, String>>> {

    @Override
    public Iterable<String> keys(final Iterable<Map.Entry<String, String>> carrier) {
        Set<String> keys = new HashSet<>();
        for (Map.Entry<String, String> entry : carrier) {
            keys.add(entry.getKey());
        }
        return keys;
    }

    @Override
    public String get(final Iterable<Map.Entry<String, String>> carrier, final String key) {
        if (carrier == null) {
            return null;
        }
        for (Map.Entry<String, String> entry : carrier) {
            if (entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }
}
