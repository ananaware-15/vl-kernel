package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vavr.CheckedFunction0;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

public class CircuitBreakerProxy implements InvocationHandler {

    private final Object target;
    private final TLCircuitBreaker circuitBreaker;

    /**
     * Create a new circuit breaker proxy object.
     *
     * @param target          - Proxy target (implementation object)
     * @param targetInterface - Proxy interface
     * @param <T>             - Proxy interface type
     * @return New proxy object
     */
    @SuppressWarnings("unchecked")
    public static <T> T newProxyInstance(T target, Class<T> targetInterface) {
        return (T) Proxy.newProxyInstance(
                CircuitBreakerProxy.class.getClassLoader(),
                new Class[]{targetInterface},
                new CircuitBreakerProxy(target, targetInterface));
    }

    /**
     * Construct the circuit breaker.
     *
     * @param target          - Implementation class to be called by the proxy
     * @param targetInterface - Proxy interface
     */
    CircuitBreakerProxy(Object target, Class<?> targetInterface) {
        this.target = target;

        var registry = ResourceCircuitBreakerRegistry.getInstance();
        this.circuitBreaker = registry.getCircuitBreaker(targetInterface);
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        circuitBreaker.getLogger().trace("Invoking {} proxy for method {}",
                circuitBreaker.getDisplayName(), method.getName());

        Class<?> returnType = method.getReturnType();
        if (returnType.isAssignableFrom(Single.class)) {
            return executeSingle(method, args)
                    .onErrorResumeNext(ex -> Single.error(mapException(ex)));

        } else if (returnType.isAssignableFrom(Maybe.class)) {
            return executeMaybe(method, args)
                    .onErrorResumeNext(ex -> {
                        return Maybe.error(mapException(ex));
                    });

        } else if (returnType.isAssignableFrom(Completable.class)) {
            return executeCompletable(method, args)
                    .onErrorResumeNext(ex -> Completable.error(mapException(ex)));

        } else if (returnType.isAssignableFrom(Try.class)) {
            CheckedFunction0<?> supplier = circuitBreaker.decorateCheckedSupplier(() -> {
                try {
                    return ((Try<?>) method.invoke(target, args)).get();
                } catch (Try.NonFatalException ex) {
                    throw ex.getCause();
                }
            });

            return io.vavr.control.Try.of(supplier)
                    .map(Try::success)
                    .recover(ex -> Try.failure(mapException(ex)))
                    .get();

        } else {
            // Just proxy the call, don't apply the circuit breaker
            // For methods such as TLDBClient.createWriteBatch()
            return method.invoke(target, args);
        }
    }

    private Single<?> executeSingle(Method method, Object[] args) {
        return circuitBreaker.executeSingle(() -> {
            circuitBreaker.getLogger().info("SJK ----- num calls BEFORE [{}]",
                    circuitBreaker.getMetrics().getNumberOfSuccessfulCalls());

            try {
                return (Single<?>) method.invoke(target, args);
            } catch (Throwable ex) {
                return Single.error(ex);
            }
        }).doOnSuccess(ign -> circuitBreaker.getLogger().info("SJK ----- num calls AFTER [{}]",
                circuitBreaker.getMetrics().getNumberOfSuccessfulCalls()));
    }

    private Maybe<?> executeMaybe(Method method, Object[] args) {
        return circuitBreaker.executeMaybe(() -> {
            try {
                return (Maybe<?>) method.invoke(target, args);
            } catch (Throwable ex) {
                return Maybe.error(ex);
            }
        });
    }

    private Completable executeCompletable(Method method, Object[] args) {
        return circuitBreaker.executeCompletable(() -> {
            try {
                return (Completable) method.invoke(target, args);
            } catch (Throwable ex) {
                return Completable.error(ex);
            }
        });
    }

    private Throwable mapException(Throwable ex) {
        if (ex instanceof CallNotPermittedException) {
            return res4jExceptionToDnpException((CallNotPermittedException) ex);
        } else if (ex instanceof RequestNotPermitted) {
            return res4jExceptionToDnpException((RequestNotPermitted) ex);
        } else {
            return ex;
        }
    }

    private DnpException res4jExceptionToDnpException(CallNotPermittedException ex) {
        String msg = "Circuit breaker open for resource " + circuitBreaker.getFailureReasons();
        return new ServiceTemporaryUnavailableException(msg, ex);
    }

    private DnpException res4jExceptionToDnpException(RequestNotPermitted ex) {
        String msg = "Rate limiter in effect for resource " + circuitBreaker.getFailureReasons();
        return new ServiceTemporaryUnavailableException(msg, ex);
    }
}
