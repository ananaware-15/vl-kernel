package com.tracelink.dnp.sdk.pool.impl;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.models.Cancelable;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class ReferencedObjectImpl<T extends Cancelable> implements ReferencedObject<T> {

    private final GenericReferencedObjectPoolImpl<T> owningPool;
    private T data;
    private final AtomicInteger refCount = new AtomicInteger(0);
    private final AtomicBoolean released = new AtomicBoolean(false);
    private ContextLogger logger;
    private boolean cancelIfExecuting = false;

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
        return Optional.ofNullable(data).map(d -> refCount.incrementAndGet()).orElse(0);
    }

    @Override
    public boolean release() {
        if (refCount.decrementAndGet() == 0) {
            forceRelease(false);
        }

        return refCount.get() <= 0;
    }

    @Override
    public void forceRelease(boolean cancelIfExecuting) {
        this.cancelIfExecuting = cancelIfExecuting;
        refCount.set(0);
        if (released.compareAndSet(false, true)) {
            owningPool.returnObject(this);
        }
        logger = null;
    }

    @Override
    public boolean isActive() {
        return refCount.get() > 0 && Objects.nonNull(data);
    }

    ReferencedObject<T> activate(ContextLogger logger) {
        this.logger = logger;
        refCount.set(1);
        released.set(false);
        return this;
    }

    ContextLogger logger() {
        return logger;
    }

    void close() {
        Optional.ofNullable(data).ifPresent(d -> Try.run(() -> d.close(cancelIfExecuting)));
        data = null;
    }
}
