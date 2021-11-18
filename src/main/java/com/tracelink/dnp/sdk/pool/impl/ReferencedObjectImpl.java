package com.tracelink.dnp.sdk.pool.impl;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.utils.functional.Try;

import java.io.Closeable;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

public class ReferencedObjectImpl<T extends Closeable> implements ReferencedObject<T> {

    private final GenericReferencedObjectPoolImpl<T> owningPool;
    private T data;
    private final AtomicInteger refCount = new AtomicInteger(0);
    private ContextLogger logger;

    ReferencedObjectImpl(GenericReferencedObjectPoolImpl<T> owningPool, T data) {
        this.owningPool = owningPool;
        this.data = data;
    }

    @Override
    public T data() {
        return data;
    }

    @Override
    public int retain() {
        return refCount.incrementAndGet();
    }

    @Override
    public boolean release() {
        if (refCount.decrementAndGet() == 0) {
            owningPool.returnObject(this);
            logger = null;
        }

        return refCount.get() <= 0;
    }

    @Override
    public boolean isActive() {
        return refCount.get() > 0;
    }

    ReferencedObject<T> activate(ContextLogger logger) {
        this.logger = logger;
        refCount.set(1);
        return this;
    }

    ContextLogger logger() {
        return logger;
    }

    void close() {
        Optional.ofNullable(data).ifPresent(d -> Try.run(d::close));
        data = null;
        logger.info("BUGBUG Closed ReferencedObjectImpl {}", this.hashCode());
    }
}
