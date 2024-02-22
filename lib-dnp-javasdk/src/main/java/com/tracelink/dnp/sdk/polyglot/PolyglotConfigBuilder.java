package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptConfig;

import java.util.Map;
import java.util.function.Supplier;

public class PolyglotConfigBuilder {

    private static final Map<Language, Supplier<PolyglotConfig>> FACTORIES;

    static {
        FACTORIES = Maps.newHashMap();
        FACTORIES.put(Language.JavaScript, JavaScriptConfig::new);
        FACTORIES.put(Language.JavaScriptLegacy, JavaScriptConfig::new);
    }

    private Language language;

    public Language getLanguage() {
        return language;
    }

    public PolyglotConfigBuilder withLanguage(Language language) {
        this.language = language;
        return this;
    }

    /**
     * Build PolyglotConfig.
     *
     * @return PolyglotConfig
     */
    public PolyglotConfig build() {
        var builder = FACTORIES.get(language);
        if (builder == null) {
            throw new IllegalArgumentException("Invalid language [" + language + "]");
        }

        return builder.get();
    }
}
