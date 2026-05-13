package com.tracelink.dnp.api.context.worldview.custompersister.query;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.graalvm.polyglot.HostAccess;

import java.util.HashMap;
import java.util.Map;

/**
 * Carries translation-related metadata for custom persister search requests.
 */
@JsClass(displayName = "TranslationMetadata")
public class TranslationMetadata {
    private final Map<String, Object> values;

    /**
     * Creates an empty translation metadata container.
     */
    public TranslationMetadata() {
        this.values = new HashMap<>();
    }

    /**
     * Creates a translation metadata container using the supplied values.
     *
     * @param values translation metadata values
     */
    public TranslationMetadata(Map<String, Object> values) {
        this.values = values == null ? new HashMap<>() : new HashMap<>(values);
    }

    /**
     * Returns the translation metadata values.
     *
     * @return translation metadata values
     */
    @JsProperty(type = Object.class, name = "values", description = "Translation metadata values")
    @JsonGetter("values")
    @HostAccess.Export
    public Map<String, Object> values() {
        return values;
    }
}
