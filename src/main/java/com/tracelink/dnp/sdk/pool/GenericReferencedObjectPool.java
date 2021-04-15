package com.tracelink.dnp.sdk.pool;

import com.tracelink.dnp.sdk.pool.impl.GenericReferencedObjectPoolBuilder;
import com.tracelink.dnp.utils.functional.Try;

public interface GenericReferencedObjectPool<T> {

    /**
     * Get the pool name.
     *
     * @return Pool name
     */
    String name();

    /**
     * Borrow an object from the pool.  May wait a short period of time if the pool is empty
     * for an object to become available.
     *
     * Returned ReferencedPooledObject objects will have a reference count of 1.
     *
     * The ReferencedPooledObject object is not explicitly returned to the pool, rather
     * it's {@code release} method must be called.  If releasing causes the object's reference
     * count to fall to 0 it is automatically returned to the pool.
     *
     * @return Borrowed object, or failure if pool is empty
     */
    Try<ReferencedObject<T>> borrowObject();

    /**
     * Tries to ensure that the minimum number of idle instances are available in the pool.
     *
     * @return Success(null) or Failure(Exception)
     */
    Try<Void> preparePool();

    /**
     * Create a new pool builder.
     *
     * @return New pool builder.
     */
    static <T> GenericReferencedObjectPoolBuilder<T> builder() {
        return new GenericReferencedObjectPoolBuilder<>();
    }
}
