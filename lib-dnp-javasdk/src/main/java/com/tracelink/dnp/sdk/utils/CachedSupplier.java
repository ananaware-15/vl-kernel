package com.tracelink.dnp.sdk.utils;

import java.util.function.Supplier;

public class CachedSupplier<T> {

    private final Object lock = new Object();
    private final Supplier<T> delegate;
    private T data = null;

    /**
     * Construct a CachedSupplier.
     *
     * @param delegate - Supplier to call for data
     */
    public CachedSupplier(Supplier<T> delegate) {
        this.delegate = delegate;
    }

    /**
     * Get the result.  If the result isn't set yet the delegate is invoked and the result is cached.
     *
     * @return A result
     */
    public T get() {
        if (data == null) {
            synchronized (lock) {
                if (data == null) {
                    data = delegate.get();
                }
            }
        }

        return data;
    }

    /**
     * Invalidate the cached data.
     */
    public void invalidate() {
        synchronized (lock) {
            data = null;
        }
    }
}
