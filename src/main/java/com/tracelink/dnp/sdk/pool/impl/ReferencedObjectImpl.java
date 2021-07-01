package com.tracelink.dnp.sdk.pool.impl;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.pool.ReferencedObject;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicInteger;

public class ReferencedObjectImpl<T extends Closeable> implements ReferencedObject<T> {

    private final GenericReferencedObjectPoolImpl<T> owningPool;
    private final T data;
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
    public int refCount() {
        return refCount.get();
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

        return refCount() <= 0;
    }

    ReferencedObject<T> activate(ContextLogger logger) {
        this.logger = logger;
        refCount.set(1);
        return this;
    }

    ContextLogger logger() {
        return logger;
    }
}
