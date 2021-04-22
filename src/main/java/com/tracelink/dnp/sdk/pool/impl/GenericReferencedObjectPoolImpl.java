package com.tracelink.dnp.sdk.pool.impl;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.pool2.impl.GenericObjectPool;

import java.util.Map;
import java.util.function.ToDoubleFunction;

import static com.tracelink.dnp.sdk.utils.TitleBanner.logAlert;

public class GenericReferencedObjectPoolImpl<T> implements GenericReferencedObjectPool<T> {

    private static final long BORROW_BLOCK_TIMEOUT_MS = 1000;

    private final String name;
    private final ContextLogger logger;
    private final GenericObjectPool<ReferencedObject<T>> objectPool;

    /**
     * Construct GenericReferencedObjectPoolImpl.
     *
     * @param builder - Pool builder
     */
    @SuppressWarnings("unchecked")
    GenericReferencedObjectPoolImpl(GenericReferencedObjectPoolBuilder<T> builder) {
        builder.validate();

        name = builder.getName();
        logger = builder.getLogger();

        var factory = new ReferencedObjectFactory<>(this, builder.getObjectSupplier());
        objectPool = new GenericObjectPool<ReferencedObject<T>>(
                factory,
                builder.getPoolConfig(),
                builder.getAbandonedConfig());

        addGauge("numActive", GenericObjectPool::getNumActive);
        addGauge("numIdle", GenericObjectPool::getNumIdle);
        addGauge("numWaiters", GenericObjectPool::getNumWaiters);
        addCounter("borrowedCount", GenericObjectPool::getBorrowedCount);
        addCounter("returnedCount", GenericObjectPool::getReturnedCount);
        addCounter("createdCount", GenericObjectPool::getCreatedCount);
        addCounter("destroyedCount", GenericObjectPool::getDestroyedCount);

        logAlert(logger, String.format("CREATED OBJECT POOL <%s> : %s : %s : %s",
                builder.getType().getSimpleName(),
                name,
                builder.getPoolConfig(),
                builder.getAbandonedConfig() == null
                        ? "AbandonedConfig []"
                        : builder.getAbandonedConfig().toString()));
    }

    private void addGauge(String metricName, ToDoubleFunction<GenericObjectPool<?>> valueFunction) {
        DefaultMetricRegistry.instance()
                .gauge(getClass(), metricName, objectPool, valueFunction, Pair.of("name", name));
    }

    private void addCounter(String metricName, ToDoubleFunction<GenericObjectPool<?>> valueFunction) {
        DefaultMetricRegistry.instance()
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
        return Try.of(() -> objectPool.borrowObject(BORROW_BLOCK_TIMEOUT_MS))
                .onSuccess(obj -> logger.trace("Pool [{}] borrowed [{}]", name, obj.hashCode()))
                .onFailure(ex -> logger.error("Failed to borrow from pool [" + name + "]", ex))
                .mapException(ex -> new ServiceTemporaryUnavailableException(
                        "Unable to allocate object from pool [" + name + "]",
                        ex));
    }

    @Override
    public Map<String, Object> getStats() {
        return Map.of(
                "numActive", objectPool.getNumActive(),
                "numIdle", objectPool.getNumIdle(),
                "numWaiters", objectPool.getNumWaiters(),
                "borrowedCount", objectPool.getBorrowedCount(),
                "returnedCount", objectPool.getReturnedCount(),
                "createdCount", objectPool.getCreatedCount(),
                "destroyedCount", objectPool.getDestroyedCount()
        );
    }

    void returnObject(ReferencedObject<T> obj) {
        Try.run(() -> objectPool.returnObject(obj))
                .onSuccess(() -> logger.trace("Pool [{}] returned [{}]", name, obj.hashCode()))
                .onFailure(ex -> logger.error("Failed to return object to pool [" + name + "]", ex));
    }
}
