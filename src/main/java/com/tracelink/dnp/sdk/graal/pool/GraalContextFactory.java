package com.tracelink.dnp.sdk.graal.pool;

import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.PooledObjectFactory;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.graalvm.polyglot.Context;

import java.util.Map;

class GraalContextFactory implements PooledObjectFactory<GraalContext> {

    private final GraalEngine engine;
    private final Map<String, String> contextOptions;
    private final String deployedAt;

    public GraalContextFactory(GraalEngine engine, Map<String, String> contextOptions, String deployedAt) {
        this.engine = engine;
        this.contextOptions = contextOptions;
        this.deployedAt = deployedAt;
    }

    @Override
    public PooledObject<GraalContext> makeObject() {
        return new DefaultPooledObject<>(engine.newContext(contextOptions, deployedAt));
    }

    @Override
    public void destroyObject(PooledObject<GraalContext> pooledObject) {
        Try.run(() -> pooledObject.getObject().close());
    }

    @Override
    public boolean validateObject(PooledObject<GraalContext> pooledObject) {
        return true;
    }

    @Override
    public void activateObject(PooledObject<GraalContext> pooledObject) {
        // Nothing to do
    }

    @Override
    public void passivateObject(PooledObject<GraalContext> pooledObject) {
        //this will reset the context when context reset is available
    }
}
