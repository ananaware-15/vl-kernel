package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.HostAccess;

import java.util.Objects;

@FunctionalInterface
public interface HostExportConsumer<T> {

    /**
     * Performs this operation on the given argument.
     *
     * @param value the input argument
     */
    @HostAccess.Export
    void accept(T value);

    /**
     * Returns a composed {@code Consumer} that performs, in sequence, this
     * operation followed by the {@code after} operation. If performing either
     * operation throws an exception, it is relayed to the caller of the
     * composed operation.  If performing this operation throws an exception,
     * the {@code after} operation will not be performed.
     *
     * @param after the operation to perform after this operation
     * @return a composed {@code Consumer} that performs in sequence this operation followed by the {@code after}
     *         operation
     * @throws NullPointerException if {@code after} is null
     */
    default java.util.function.Consumer<T> andThen(java.util.function.Consumer<? super T> after) {
        Objects.requireNonNull(after);
        return (T value) -> {
            accept(value);
            after.accept(value);
        };
    }
}
