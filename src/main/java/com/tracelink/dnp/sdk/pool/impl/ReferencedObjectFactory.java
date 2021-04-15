package com.tracelink.dnp.sdk.pool.impl;

import com.tracelink.dnp.sdk.pool.ReferencedObject;
import org.apache.commons.pool2.BasePooledObjectFactory;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;

import java.util.function.Supplier;

public class ReferencedObjectFactory<T> extends BasePooledObjectFactory<ReferencedObject<T>> {

    private final GenericReferencedObjectPoolImpl<T> owningPool;
    private final Supplier<T> objectSupplier;

    ReferencedObjectFactory(GenericReferencedObjectPoolImpl<T> owningPool, Supplier<T> objectSupplier) {
        this.owningPool = owningPool;
        this.objectSupplier = objectSupplier;
    }

    @Override
    public ReferencedObject<T> create() throws Exception {
        return new ReferencedObjectImpl<>(owningPool, objectSupplier.get());
    }

    @Override
    public PooledObject<ReferencedObject<T>> wrap(ReferencedObject<T> obj) {
        return new DefaultPooledObject<>(obj);
    }
}
