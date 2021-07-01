package com.tracelink.dnp.sdk.pool;

import java.io.Closeable;

public interface ReferencedObject<T extends Closeable> {

    /**
     * Get the data.
     *
     * @return Object data
     */
    T data();

    /**
     * Get the reference count of this object.
     *
     * @return Reference count, if 0 this object has been deallocated
     */
    int refCount();

    /**
     * Increment the reference count by 1.
     *
     * @return The new count after the increment
     */
    int retain();

    /**
     * Decreases the reference count by 1 and deallocates this object if the reference count reaches 0.
     *
     * @return True if the reference count became 0 and this object has been deallocated
     */
    boolean release();
}
