package com.tracelink.dnp.sdk.pool.impl;

import com.tracelink.dnp.sdk.models.Cancelable;
import org.apache.commons.pool2.BasePooledObjectFactory;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;

import java.util.function.Supplier;

public class ReferencedObjectFactory<T extends Cancelable> extends BasePooledObjectFactory<ReferencedObjectImpl<T>> {

    private final GenericReferencedObjectPoolImpl<T> owningPool;
    private final Supplier<T> objectSupplier;

    ReferencedObjectFactory(GenericReferencedObjectPoolImpl<T> owningPool, Supplier<T> objectSupplier) {
        this.owningPool = owningPool;
        this.objectSupplier = objectSupplier;
    }

    @Override
    public ReferencedObjectImpl<T> create() throws Exception {
        return new ReferencedObjectImpl<>(owningPool, objectSupplier.get());
    }

    @Override
    public PooledObject<ReferencedObjectImpl<T>> wrap(ReferencedObjectImpl<T> obj) {
        return new DefaultPooledObject<>(obj);
    }

    @Override
    public void destroyObject(PooledObject<ReferencedObjectImpl<T>> pooledObject) {
        pooledObject.getObject().close();
    }
}
