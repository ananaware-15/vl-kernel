package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.graal.JsExecutor;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptExecutor;

import java.util.Map;
import java.util.function.Function;

public class PolyglotExecutorBuilder {

    private static final Map<Language, Function<PolyglotExecutorBuilder, PolyglotExecutor>> FACTORIES;

    static {
        FACTORIES = Maps.newHashMap();
        FACTORIES.put(Language.JavaScript, JavaScriptExecutor::new);
        FACTORIES.put(Language.JavaScriptLegacy, JsExecutor::new);
    }

    private Language language;
    private MetricRegistry metricRegistry;

    public Language getLanguage() {
        return language;
    }

    public PolyglotExecutorBuilder withLanguage(Language language) {
        this.language = language;
        return this;
    }

    public MetricRegistry getMetricRegistry() {
        return metricRegistry;
    }

    public PolyglotExecutorBuilder withMetricRegistry(MetricRegistry metricRegistry) {
        this.metricRegistry = metricRegistry;
        return this;
    }

    /**
     * Build PolyglotExecutor.
     *
     * @return PolyglotExecutor
     */
    public PolyglotExecutor build() {
        var builder = FACTORIES.get(language);
        if (builder == null) {
            throw new IllegalArgumentException("Invalid language [" + language + "]");
        }

        return builder.apply(this);
    }
}
