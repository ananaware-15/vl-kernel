package com.tracelink.dnp.sdk.graal;

import org.graalvm.polyglot.HostAccess;

import java.util.function.Function;

@FunctionalInterface
public interface GraalFunction<T, R> extends Function<T, R> {

    /**
     * Applies this function to the given argument.
     *
     * @param value the function argument
     * @return the function result
     */
    @HostAccess.Export
    R apply(T value);
}
