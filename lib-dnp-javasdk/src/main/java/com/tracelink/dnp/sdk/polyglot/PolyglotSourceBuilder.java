package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptPolyglotSource;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class PolyglotSourceBuilder {

    private static final Map<Language, Function<PolyglotSourceBuilder, PolyglotSource>> FACTORIES;

    static {
        FACTORIES = Maps.newHashMap();
        FACTORIES.put(Language.JavaScript, JavaScriptPolyglotSource::new);
        FACTORIES.put(Language.JavaScriptLegacy, GraalSource::new);
    }

    private Language language;
    private String name;
    private Path path;
    private String characters;
    private boolean isCached = true;
    private boolean isInternal = false;
    private List<String> exports = Collections.emptyList();

    public Language getLanguage() {
        return language;
    }

    public PolyglotSourceBuilder withLanguage(Language language) {
        this.language = language;
        return this;
    }

    public String getName() {
        return name;
    }

    public PolyglotSourceBuilder withName(String name) {
        this.name = name;
        return this;
    }

    public Path getPath() {
        return path;
    }

    public PolyglotSourceBuilder withPath(Path path) {
        this.path = path;
        return this;
    }

    public String getCharacters() {
        return characters;
    }

    public PolyglotSourceBuilder withCharacters(String characters) {
        this.characters = characters;
        return this;
    }

    public boolean isCached() {
        return isCached;
    }

    public PolyglotSourceBuilder withCached(boolean cached) {
        isCached = cached;
        return this;
    }

    public boolean isInternal() {
        return isInternal;
    }

    public PolyglotSourceBuilder withInternal(boolean internal) {
        isInternal = internal;
        return this;
    }

    public List<String> getExports() {
        return exports;
    }

    public PolyglotSourceBuilder withExports(List<String> exports) {
        this.exports = exports;
        return this;
    }

    public PolyglotSourceBuilder withResource(String location) {
        return withName(location).withCharacters(loadResource(location)).withInternal(true);
    }

    /**
     * Build a new PolyglotSource.
     *
     * @return PolyglotSource
     */
    public PolyglotSource build() {
        var builder = FACTORIES.get(language);
        if (builder == null) {
            throw new IllegalArgumentException("Invalid language [" + language + "]");
        }

        return builder.apply(this);
    }
}
