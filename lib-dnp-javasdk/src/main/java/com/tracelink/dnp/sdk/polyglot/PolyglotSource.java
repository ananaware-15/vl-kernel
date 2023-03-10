package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.Source;

public interface PolyglotSource {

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
     * Create a new source builder.
     *
     * @return New builder
     */
    static PolyglotSourceBuilder builder() {
        return new PolyglotSourceBuilder();
    }
}
