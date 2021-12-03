package com.tracelink.dnp.sdk.pool.impl;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.Cancelable;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.pool2.impl.AbandonedConfig;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.util.function.Supplier;

@SuppressWarnings("rawtypes")
public class GenericReferencedObjectPoolBuilder<T extends Cancelable> {

    private String name;
    private Class<T> type;
    private ContextLogger logger;
    private ModuleContext moduleContext;
    private Supplier<T> objectSupplier;
    private GenericObjectPoolConfig poolConfig;
    private AbandonedConfig abandonedConfig;

    public GenericReferencedObjectPoolBuilder() {
    }

    public String getName() {
        return name;
    }

    public GenericReferencedObjectPoolBuilder<T> withName(String name) {
        this.name = name;
        return this;
    }

    public Class<T> getType() {
        return type;
    }

    public GenericReferencedObjectPoolBuilder<T> withType(Class<T> type) {
        this.type = type;
        return this;
    }

    public ContextLogger getLogger() {
        return logger;
    }

    public GenericReferencedObjectPoolBuilder<T> withLogger(ContextLogger logger) {
        this.logger = logger;
        return this;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public GenericReferencedObjectPoolBuilder<T> withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public Supplier<T> getObjectSupplier() {
        return objectSupplier;
    }

    public GenericReferencedObjectPoolBuilder<T> withObjectSupplier(Supplier<T> objectSupplier) {
        this.objectSupplier = objectSupplier;
        return this;
    }

    public GenericObjectPoolConfig getPoolConfig() {
        return poolConfig;
    }

    public GenericReferencedObjectPoolBuilder<T> withPoolConfig(GenericObjectPoolConfig poolConfig) {
        this.poolConfig = poolConfig;
        return this;
    }

    public AbandonedConfig getAbandonedConfig() {
        return abandonedConfig;
    }

    public GenericReferencedObjectPoolBuilder<T> withAbandonedConfig(AbandonedConfig abandonedConfig) {
        this.abandonedConfig = abandonedConfig;
        return this;
    }

    /**
     * Build pool.
     *
     * @return GenericReferencedObjectPool
     */
    public GenericReferencedObjectPool<T> build() {
        return new GenericReferencedObjectPoolImpl<>(this);
    }

    /**
     * Verify that the configuration is valid.
     */
    public void validate() {
        throwIfEmpty(name, "name");
        throwIfNull(logger, "ContextLogger");
        throwIfNull(moduleContext, "moduleContext");
        throwIfNull(objectSupplier, "objectSupplier");
        throwIfNull(poolConfig, "GenericObjectPoolConfig");
    }

    private static void throwIfNull(Object obj, String name) {
        if (obj == null) {
            throw new IllegalArgumentException("Pool builder missing required option: " + name);
        }
    }

    @SuppressWarnings("SameParameterValue")
    private static void throwIfEmpty(String str, String name) {
        if (StringUtils.isEmpty(str)) {
            throw new IllegalArgumentException("Pool builder missing required option: " + name);
        }
    }
}
