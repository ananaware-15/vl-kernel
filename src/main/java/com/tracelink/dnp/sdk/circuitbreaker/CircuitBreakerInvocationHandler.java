package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.utils.Utils;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.collections4.ListUtils;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.TimeoutException;

public abstract class CircuitBreakerInvocationHandler implements InvocationHandler {

    private final Object target;
    private final ContextLogger logger;
    private final CircuitBreaker circuitBreaker;

    /**
     * Construct the circuit breaker.
     *
     * @param target        - Implementation class to be called by the proxy
     * @param moduleContext - Module context
     */
    CircuitBreakerInvocationHandler(Object target, ModuleContext moduleContext) {
        this.target = target;
        this.logger = Utils.createStartUpLogger(getClass(), null);

        String circuitBreakerName = target.getClass().getName();
        logger.addBusinessContext("circuitBreakerName", circuitBreakerName);

        Class<? extends Throwable>[] errorClasses =
                ListUtils.union(getBaseException(), getCustomExceptions()).toArray(Class[]::new);

        CircuitBreakerConfig circuitBreakerConfig =
                TLCircuitBreakerConfig.fromConfig(moduleContext.getConfigMap(), circuitBreakerName)
                        .toResilience4jConfigBuilder()
                        .recordExceptions(errorClasses)
                        .build();

        circuitBreaker = CircuitBreaker.of(circuitBreakerName, circuitBreakerConfig);
        circuitBreaker.getEventPublisher()
                .onError(event -> logger.error("Circuit Breaker Error", event.getThrowable()))
                .onStateTransition(event -> {
                    if (event.getEventType() != CircuitBreakerEvent.Type.SUCCESS) {
                        logger.info("Circuit Breaker Event: {}, transition {} -> {}",
                                event.getEventType().name(),
                                event.getStateTransition().getFromState().name(),
                                event.getStateTransition().getToState().name());
                    }
                });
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

        } else {
            throw new UnsupportedOperationException("Cannot proxy with return type " + returnType.getName());
        }
    }

    protected abstract List<Class<? extends Throwable>> getCustomExceptions();

    private List<Class<? extends Throwable>> getBaseException() {
        return Lists.newArrayList(InternalServerErrorException.class, TimeoutException.class);
    }
}
