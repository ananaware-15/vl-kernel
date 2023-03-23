package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptInterop;

import java.util.Map;
import java.util.function.Function;

public class PolyglotInteropBuilder {

    private static final Map<Language, Function<PolyglotInteropBuilder, PolyglotInterop>> FACTORIES;

    static {
        FACTORIES = Maps.newHashMap();
        FACTORIES.put(Language.JavaScript, JavaScriptInterop::new);
        FACTORIES.put(Language.JavaScriptLegacy, JsJava::new);
    }

    private Language language;
    private PolyglotContext context;
    private ContextLogger logger;

    public Language getLanguage() {
        return language;
    }

    public PolyglotInteropBuilder withLanguage(Language language) {
        this.language = language;
        return this;
    }

    public PolyglotContext getContext() {
        return context;
    }

    public PolyglotInteropBuilder withContext(PolyglotContext context) {
        this.context = context;
        return this;
    }

    public ContextLogger getLogger() {
        return logger;
    }

    public PolyglotInteropBuilder withLogger(ContextLogger logger) {
        this.logger = logger;
        return this;
    }

    /**
     * Build PolyglotInterop.
     *
     * @return PolyglotInterop
     */
    public PolyglotInterop build() {
        var builder = FACTORIES.get(language);
        if (builder == null) {
            throw new IllegalArgumentException("Invalid language [" + language + "]");
        }

        return builder.apply(this);
    }
}
