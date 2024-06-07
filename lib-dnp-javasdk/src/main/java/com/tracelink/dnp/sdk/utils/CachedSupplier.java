package com.tracelink.dnp.sdk.utils;

import java.lang.ref.WeakReference;
import java.util.Optional;
import java.util.function.Supplier;

public class CachedSupplier<T> {

    private final Object lock = new Object();
    private final Supplier<T> delegate;
    private WeakReference<T> dataRef;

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
        if (isEmpty()) {
            synchronized (lock) {
                if (isEmpty()) {
                    dataRef = new WeakReference<>(delegate.get());
                }
            }
        }

        return dataRef.get();
    }

    /**
     * Invalidate the cached data.
     */
    public void invalidate() {
        synchronized (lock) {
            Optional.ofNullable(dataRef).ifPresent(WeakReference::clear);
            dataRef = null;
        }
    }

    private boolean isEmpty() {
        return dataRef == null || dataRef.get() == null;
    }
}
