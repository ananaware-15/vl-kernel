package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

public class CircuitBreakerProxy implements InvocationHandler {

    private final Object target;
    private final ContextLogger logger;
    private final CircuitBreaker circuitBreaker;

    /**
     * Create a new circuit breaker proxy object.
     *
     * @param target          - Proxy target (implementation object)
     * @param targetInterface - Proxy interface
     * @param context         - Module context
     * @param <T>             - Proxy interface type
     * @return New proxy object
     */
    @SuppressWarnings("unchecked")
    public static <T> T newProxyInstance(T target, Class<T> targetInterface, ModuleContext context) {
        return (T) Proxy.newProxyInstance(
                CircuitBreakerProxy.class.getClassLoader(),
                new Class[]{targetInterface},
                new CircuitBreakerProxy(target, targetInterface, context));
    }

    /**
     * Construct the circuit breaker.
     *
     * @param target          - Implementation class to be called by the proxy
     * @param targetInterface - Proxy interface
     * @param moduleContext   - Module context
     */
    CircuitBreakerProxy(Object target, Class<?> targetInterface, ModuleContext moduleContext) {
        this.target = target;
        this.logger = Utils.createStartUpLogger(getClass(), moduleContext);

        CircuitBreakerRegistry registry = CircuitBreakerRegistryCollection.get(moduleContext);
        this.circuitBreaker = registry.getCircuitBreaker(targetInterface);
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        logger.info("Invoking proxy for method " + method.getName());

        Class<?> returnType = method.getReturnType();
        if (returnType.isAssignableFrom(Single.class)) {
            return ((Single<?>) method.invoke(target, args))
                    .doOnSuccess(ign -> logger.info("Proxy Single success"))
                    .doOnError(ex -> logger.error("Proxy Single error", ex));

        } else if (returnType.isAssignableFrom(Maybe.class)) {
            return ((Maybe<?>) method.invoke(target, args))
                    .doOnSuccess(ign -> logger.info("Proxy Maybe success"))
                    .doOnComplete(() -> logger.info("Proxy Maybe complete"))
                    .doOnError(ex -> logger.error("Proxy Maybe error", ex));

        } else if (returnType.isAssignableFrom(Completable.class)) {
            return ((Completable) method.invoke(target, args))
                    .doOnComplete(() -> logger.info("Proxy Completable complete"))
                    .doOnError(ex -> logger.error("Proxy Completable error", ex));

        } else if (returnType.isAssignableFrom(Try.class)) {
            return ((Try<?>) method.invoke(target, args))
                    .onSuccess(ign -> logger.info("Proxy Try success"))
                    .onFailure(ex -> logger.error("Proxy Try error", ex));

        } else {
            throw new UnsupportedOperationException("Cannot proxy with return type " + returnType.getName());
        }
    }
}
