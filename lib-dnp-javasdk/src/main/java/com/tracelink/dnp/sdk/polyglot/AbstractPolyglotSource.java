package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.sdk.utils.GlobalConstants;
import org.graalvm.polyglot.Source;

import java.nio.file.Path;
import java.util.List;

public abstract class AbstractPolyglotSource implements PolyglotSource {

    private final Language language;
    private final Source source;
    private final List<String> exports;

    /**
     * Construct AbstractPolyglotSource.
     *
     * @param language - Source language
     * @param mimeType - Mime type
     * @param builder  - Source builder
     */
    protected AbstractPolyglotSource(Language language, String mimeType, PolyglotSourceBuilder builder) {
        Source.Builder sourceBuilder;

        Path path = builder.getPath();
        if (path != null) {
            sourceBuilder = Source.newBuilder(language.id(), path.toFile()).name(builder.getName());
        } else {
            sourceBuilder = Source.newBuilder(language.id(), builder.getCharacters(), builder.getName());
        }

        this.language = language;
        this.exports = builder.getExports();
        this.source = sourceBuilder
                .mimeType(mimeType)
                .cached(builder.isCached())
                .internal(builder.isInternal())
                .buildLiteral();
    }

    /**
     * Get the source language.
     *
     * @return Language
     */
    public Language getLanguage() {
        return language;
    }

    /**
     * Get the underlying Graal Source.
     *
     * @return Source
     */
    @Override
    public Source getSource() {
        return source;
    }

    /**
     * Get the source name.
     *
     * @return Name
     */
    @Override
    public String getName() {
        return source.getName();
    }

    /**
     * Get the source simple name.
     *
     * @return Simple name
     */
    @Override
    public String getSimpleName() {
        if (source.getName().equals(GlobalConstants.POLYGLOT_CODE_SOURCE_NAME)) {
            return "CUSTOM_SCRIPT";
        } else {
            String[] parts = source.getName().split("/");
            return parts[parts.length - 1];
        }
    }

    /**
     * Get the list of functions exported from the source.
     *
     * @return List of exports
     */
    @Override
    public List<String> getExports() {
        return exports;
    }
}
