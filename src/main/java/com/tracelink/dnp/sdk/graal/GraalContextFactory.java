package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.PooledObjectFactory;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.graalvm.polyglot.Context;

class GraalContextFactory implements PooledObjectFactory<Context> {

    private final GraalEngine engine;

    public GraalContextFactory(GraalEngine engine) {
        this.engine = engine;
    }

    @Override
    public PooledObject<Context> makeObject() {
        return new DefaultPooledObject<>(engine.newContext());
    }

    @Override
    public void destroyObject(PooledObject<Context> pooledObject) {
        Try.run(() -> pooledObject.getObject().close());
    }

    @Override
    public boolean validateObject(PooledObject<Context> pooledObject) {
        return true;
    }

    @Override
    public void activateObject(PooledObject<Context> pooledObject) {
        // Nothing to do
    }

    @Override
    public void passivateObject(PooledObject<Context> pooledObject) {
        //this will reset the context when context reset is available
    }
}
