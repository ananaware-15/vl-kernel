package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.HostAccess;

@FunctionalInterface
public interface HostExportConsumer<T> extends java.util.function.Consumer<T> {

    /**
     * Performs this operation on the given argument.
     *
     * @param value the input argument
     */
    @HostAccess.Export
    void accept(T value);
}
