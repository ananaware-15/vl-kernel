package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.PooledObjectFactory;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.graalvm.polyglot.Context;

import java.util.List;

class GraalContextFactory implements PooledObjectFactory<Context> {

    private final GraalEngine engine;
    private final List<Pair<String, String>> contextOptions;

    public GraalContextFactory(GraalEngine engine, List<Pair<String, String>> contextOptions) {
        this.engine = engine;
        this.contextOptions = contextOptions;
    }

    @Override
    public PooledObject<Context> makeObject() {
        return new DefaultPooledObject<>(engine.newContext(contextOptions));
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
