package com.tracelink.dnp.sdk.pool.impl;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.Cancelable;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.pool2.impl.GenericObjectPool;

import java.util.Map;
import java.util.Optional;
import java.util.function.ToDoubleFunction;

import static com.tracelink.dnp.sdk.utils.TitleBanner.logAlert;

public class GenericReferencedObjectPoolImpl<T extends Cancelable> implements GenericReferencedObjectPool<T> {

    private static final long BORROW_BLOCK_TIMEOUT_MS = 5000;

    private final String name;
    private final ContextLogger contextLogger;
    private final GenericObjectPool<ReferencedObjectImpl<T>> objectPool;

    /**
     * Construct GenericReferencedObjectPoolImpl.
     *
     * @param builder - Pool builder
     */
    @SuppressWarnings("unchecked")
    GenericReferencedObjectPoolImpl(GenericReferencedObjectPoolBuilder<T> builder) {
        builder.validate();

        name = builder.getName();
        contextLogger = builder.getLogger();

        var factory = new ReferencedObjectFactory<>(this, builder.getObjectSupplier());
        objectPool = new GenericObjectPool<ReferencedObjectImpl<T>>(
                factory,
                builder.getPoolConfig(),
                builder.getAbandonedConfig());

        addGauge("numActive", builder.getModuleContext(), GenericObjectPool::getNumActive);
        addGauge("numIdle", builder.getModuleContext(), GenericObjectPool::getNumIdle);
        addGauge("numWaiters", builder.getModuleContext(), GenericObjectPool::getNumWaiters);
        addCounter("borrowedCount", builder.getModuleContext(), GenericObjectPool::getBorrowedCount);
        addCounter("returnedCount", builder.getModuleContext(), GenericObjectPool::getReturnedCount);
        addCounter("createdCount", builder.getModuleContext(), GenericObjectPool::getCreatedCount);
        addCounter("destroyedCount", builder.getModuleContext(), GenericObjectPool::getDestroyedCount);
        addGauge("meanActiveTimeMs", builder.getModuleContext(), GenericObjectPool::getMeanActiveTimeMillis);
        addGauge("meanBorrowWaitTimeMs", builder.getModuleContext(), GenericObjectPool::getMeanBorrowWaitTimeMillis);
        addGauge("maxBorrowWaitTimeMs", builder.getModuleContext(), GenericObjectPool::getMaxBorrowWaitTimeMillis);

        logAlert(contextLogger, String.format("CREATED OBJECT POOL <%s> : %s : %s : %s",
                builder.getType().getSimpleName(),
                name,
                builder.getPoolConfig(),
                builder.getAbandonedConfig() == null
                        ? "AbandonedConfig []"
                        : builder.getAbandonedConfig().toString()));
    }

    private void addGauge(String metricName,
                          ModuleContext moduleContext,
                          ToDoubleFunction<GenericObjectPool<?>> valueFunction) {
        DefaultMetricRegistry.instance(moduleContext)
                .gauge(getClass(), metricName, objectPool, valueFunction, Pair.of("name", name));
    }

    private void addCounter(String metricName,
                            ModuleContext moduleContext,
                            ToDoubleFunction<GenericObjectPool<?>> valueFunction) {
        DefaultMetricRegistry.instance(moduleContext)
                .counter(getClass(), metricName, objectPool, valueFunction, Pair.of("name", name));
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public Try<Void> preparePool() {
        return Try.run(objectPool::preparePool);
    }

    @Override
    public Try<ReferencedObject<T>> borrowObject() {
        return borrowObject(contextLogger);
    }

    @Override
    public Try<ReferencedObject<T>> borrowObject(ContextLogger logger) {
        ContextLogger theLogger = Optional.ofNullable(logger).orElse(contextLogger);
        return Try.of(() -> objectPool.borrowObject(BORROW_BLOCK_TIMEOUT_MS))
                .map(obj -> obj.activate(theLogger))
                .onSuccess(obj -> theLogger.trace("Pool [{}] borrowed [{}]", name, obj.hashCode()))
                .onFailure(ex -> theLogger.error("Failed to borrow from pool [" + name + "]", ex))
                .mapException(ex -> new ServiceTemporaryUnavailableException(
                        "Unable to allocate object from pool [" + name + "]",
                        ex));
    }

    @Override
    public Map<String, Object> getStats() {
        return Map.ofEntries(
                Pair.of("numActive", objectPool.getNumActive()),
                Pair.of("numIdle", objectPool.getNumIdle()),
                Pair.of("numWaiters", objectPool.getNumWaiters()),
                Pair.of("borrowedCount", objectPool.getBorrowedCount()),
                Pair.of("returnedCount", objectPool.getReturnedCount()),
                Pair.of("createdCount", objectPool.getCreatedCount()),
                Pair.of("destroyedCount", objectPool.getDestroyedCount()),
                Pair.of("meanActiveTimeMs", objectPool.getMeanActiveTimeMillis()),
                Pair.of("meanBorrowWaitTimeMs", objectPool.getMeanBorrowWaitTimeMillis()),
                Pair.of("maxBorrowWaitTimeMs", objectPool.getMaxBorrowWaitTimeMillis())
        );
    }

    @Override
    public void close() {
        objectPool.close();
    }

    void returnObject(ReferencedObjectImpl<T> obj) {
        ContextLogger theLogger = Optional.ofNullable(obj.logger()).orElse(contextLogger);
        Try.run(() -> objectPool.returnObject(obj))
                .onSuccess(() -> theLogger.trace("Pool [{}] returned [{}]", name, obj.hashCode()))
                .onFailure(ex -> theLogger.error("Failed to return object to pool [" + name + "]", ex));
    }
}
