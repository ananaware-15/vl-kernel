package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptPolyglotEngine;
import io.vertx.reactivex.core.Vertx;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

public class PolyglotEngineBuilder {

    private static final Map<Language, Function<PolyglotEngineBuilder, PolyglotEngine>> FACTORIES;

    static {
        FACTORIES = Maps.newHashMap();
        FACTORIES.put(Language.JavaScript, JavaScriptPolyglotEngine::new);
        FACTORIES.put(Language.JavaScriptLegacy, GraalEngine::new);
    }

    private Language language;
    private Vertx vertx;
    private ContextLogger logger;
    private CachedFileSystem cachedFileSystem;
    private ModuleContext moduleContext;
    private MetricRegistry metricRegistry;
    private EngineDebugOptions debugOptions;
    private List<Class<? extends Annotation>> allowAccess;

    public Language getLanguage() {
        return language;
    }

    public PolyglotEngineBuilder withLanguage(Language language) {
        this.language = language;
        return this;
    }

    public Vertx getVertx() {
        return vertx;
    }

    public PolyglotEngineBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    public ContextLogger getLogger() {
        return logger;
    }

    public PolyglotEngineBuilder withLogger(ContextLogger logger) {
        this.logger = logger;
        return this;
    }

    public CachedFileSystem getFileSystem() {
        return cachedFileSystem;
    }

    public PolyglotEngineBuilder withFileSystem(CachedFileSystem cachedFileSystem) {
        this.cachedFileSystem = cachedFileSystem;
        return this;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public PolyglotEngineBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public MetricRegistry getMetricRegistry() {
        return metricRegistry;
    }

    public PolyglotEngineBuilder withMetricRegistry(MetricRegistry metricRegistry) {
        this.metricRegistry = metricRegistry;
        return this;
    }

    public EngineDebugOptions getDebugOptions() {
        return debugOptions;
    }

    public PolyglotEngineBuilder withDebugOptions(EngineDebugOptions debugOptions) {
        this.debugOptions = debugOptions;
        return this;
    }

    public List<Class<? extends Annotation>> getAllowAccess() {
        return allowAccess;
    }

    public PolyglotEngineBuilder withAllowAccess(List<Class<? extends Annotation>> allowAccess) {
        this.allowAccess = allowAccess;
        return this;
    }

    /**
     * Build a new PolyglotEngine.
     *
     * @return PolyglotEngine
     */
    public PolyglotEngine build() {
        var builder = FACTORIES.get(language);
        if (builder == null) {
            throw new IllegalArgumentException("Invalid language [" + language + "]");
        }

        try {
            return builder.apply(this).initialize(this);
        } catch (Exception ex) {
            logger.error("Failed to create PolyglotEngine for language " + language, ex);
            throw ex;
        }
    }
}
