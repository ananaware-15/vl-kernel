package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptExecutor;

import java.util.Map;
import java.util.function.Supplier;

public class PolyglotExecutorBuilder {

    private static final Map<Language, Supplier<PolyglotExecutor>> EXECUTOR_FACTORIES;

    static {
        EXECUTOR_FACTORIES = Maps.newHashMap();
        EXECUTOR_FACTORIES.put(Language.JavaScript, JavaScriptExecutor::new);
    }

    private Language language;

    public Language getLanguage() {
        return language;
    }

    public PolyglotExecutorBuilder withLanguage(Language language) {
        this.language = language;
        return this;
    }

    /**
     * Build PolyglotExecutor.
     *
     * @return PolyglotExecutor
     */
    public PolyglotExecutor build() {
        var builder = EXECUTOR_FACTORIES.get(language);
        if (builder == null) {
            throw new IllegalArgumentException("Invalid language [" + language + "]");
        }

        return builder.get();
    }
}
