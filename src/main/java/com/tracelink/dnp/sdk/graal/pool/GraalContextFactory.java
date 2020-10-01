package com.tracelink.dnp.sdk.graal.pool;

import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import org.apache.commons.pool2.BasePooledObjectFactory;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;

import java.util.Map;

class GraalContextFactory extends BasePooledObjectFactory<GraalContext> {

    private final GraalEngine engine;
    private final Map<String, String> contextOptions;
    private final String deployedAt;

    public GraalContextFactory(GraalEngine engine, Map<String, String> contextOptions, String deployedAt) {
        this.engine = engine;
        this.contextOptions = contextOptions;
        this.deployedAt = deployedAt;
    }

    @Override
    public GraalContext create() {
        return engine.newContext(contextOptions, deployedAt);
    }

    @Override
    public PooledObject<GraalContext> wrap(GraalContext context) {
        return new DefaultPooledObject<>(context);
    }
}
