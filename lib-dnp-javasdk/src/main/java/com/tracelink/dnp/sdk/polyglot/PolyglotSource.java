package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.Source;

import java.util.List;

public interface PolyglotSource {

    /**
     * Get the source language.
     *
     * @return Language
     */
    Language getLanguage();

    /**
     * Get the underlying Graal Source.
     *
     * @return Source
     */
    Source getSource();

    /**
     * Get the source name.
     *
     * @return Name
     */
    String getName();

    /**
     * Get the source simple name.
     *
     * @return Simple name
     */
    String getSimpleName();

    /**
     * Get the list of functions exported from the source.
     *
     * @return List of exports
     */
    List<String> getExports();

    /**
     * Create a new source builder.
     *
     * @return New builder
     */
    static PolyglotSourceBuilder builder() {
        return new PolyglotSourceBuilder();
    }
}
