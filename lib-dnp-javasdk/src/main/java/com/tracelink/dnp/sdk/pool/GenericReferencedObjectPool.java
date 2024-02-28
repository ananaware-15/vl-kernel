package com.tracelink.dnp.sdk.pool;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.models.Cancelable;
import com.tracelink.dnp.sdk.pool.impl.GenericReferencedObjectPoolBuilder;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Map;

public interface GenericReferencedObjectPool<T extends Cancelable> {

    /**
     * Get the pool name.
     *
     * @return Pool name
     */
    String name();

    /**
     * Tries to ensure that the minimum number of idle instances are available in the pool.
     *
     * @return Success(null) or Failure(Exception)
     */
    Try<Void> preparePool();

    /**
     * Borrow an object from the pool.  May wait a short period of time if the pool is empty
     * for an object to become available.
     * <p>
     * Returned ReferencedObject objects will have a reference count of 1.
     * <p>
     * The ReferencedObject object is not explicitly returned to the pool, rather
     * it's {@code release} method must be called.  If releasing causes the object's reference
     * count to fall to 0 it is automatically returned to the pool.
     *
     * @return Borrowed object, or failure if pool is empty
     */
    Try<ReferencedObject<T>> borrowObject();

    /**
     * Borrow an object from the pool.  May wait a short period of time if the pool is empty
     * for an object to become available.
     * <p>
     * Returned ReferencedObject objects will have a reference count of 1.
     * <p>
     * The ReferencedObject object is not explicitly returned to the pool, rather
     * it's {@code release} method must be called.  If releasing causes the object's reference
     * count to fall to 0 it is automatically returned to the pool.
     *
     * @param logger - Context logger to use for trace/error messages
     * @return Borrowed object, or failure if pool is empty
     */
    Try<ReferencedObject<T>> borrowObject(ContextLogger logger);

    /**
     * Get a snapshot of the current pool stats.
     *
     * @return Pool stats
     */
    Map<String, Object> getStats();

    /**
     * Close the pool.
     */
    void close();

    /**
     * Create a new pool builder.
     *
     * @param <T> Pool object type
     * @return New pool builder
     */
    static <T extends Cancelable> GenericReferencedObjectPoolBuilder<T> builder() {
        return new GenericReferencedObjectPoolBuilder<>();
    }
}
