package com.tracelink.tde.sdk.functional;

import java.util.Objects;

@FunctionalInterface
public interface ThrowableFunction<T, R> {

    /**
     * Applies this function to the given argument.
     *
     * @param funcArg - The function argument
     * @return the function result
     * @throws Exception - Checked exception that lambda can throw
     */
    R apply(T funcArg) throws Exception;

    /**
     * Returns a composed function that first applies the {@code before}
     * function to its input, and then applies this function to the result.
     * If evaluation of either function throws an exception, it is relayed to
     * the caller of the composed function.
     *
     * @param <V>    - The type of input to the {@code before} function, and to the composed function
     * @param before - The function to apply before this function is applied
     * @return a composed function that first applies the {@code before} function and then applies this function
     * @throws NullPointerException if before is null
     * @see #andThen(ThrowableFunction)
     */
    default <V> ThrowableFunction<V, R> compose(ThrowableFunction<? super V, ? extends T> before) {
        Objects.requireNonNull(before);
        return (V val) -> apply(before.apply(val));
    }

    /**
     * Returns a composed function that first applies this function to
     * its input, and then applies the {@code after} function to the result.
     * If evaluation of either function throws an exception, it is relayed to
     * the caller of the composed function.
     *
     * @param <V>   - The type of output of the {@code after} function, and of the composed function
     * @param after - The function to apply after this function is applied
     * @return a composed function that first applies this function and then applies the {@code after} function
     * @throws NullPointerException if after is null
     * @see #compose(ThrowableFunction)
     */
    default <V> ThrowableFunction<T, V> andThen(ThrowableFunction<? super R, ? extends V> after) {
        Objects.requireNonNull(after);
        return (T funcArg) -> after.apply(apply(funcArg));
    }

    /**
     * Returns a function that always returns its input argument.
     *
     * @param <T> the type of the input and output objects to the function
     * @return a function that always returns its input argument
     */
    static <T> ThrowableFunction<T, T> identity() {
        return funcArg -> funcArg;
    }
}
