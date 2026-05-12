package com.tracelink.dnp.api.context.worldview.custompersister.query;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.graalvm.polyglot.HostAccess;

import java.util.HashMap;
import java.util.Map;

/**
 * Carries filtering criteria for custom persister search requests.
 */
@JsClass(displayName = "FilteringCriteria")
public class FilteringCriteria {
    private final Map<String, Object> values;

    /**
     * Creates an empty filtering criteria container.
     */
    public FilteringCriteria() {
        this.values = new HashMap<>();
    }

    /**
     * Creates a filtering criteria container using the supplied values.
     *
     * @param values filtering criteria values
     */
    public FilteringCriteria(Map<String, Object> values) {
        this.values = values == null ? new HashMap<>() : new HashMap<>(values);
    }

    /**
     * Returns the filtering criteria values.
     *
     * @return filtering criteria values
     */
    @JsProperty(type = Object.class, name = "values", description = "Filtering criteria values")
    @JsonGetter("values")
    @HostAccess.Export
    public Map<String, Object> values() {
        return values;
    }
}
