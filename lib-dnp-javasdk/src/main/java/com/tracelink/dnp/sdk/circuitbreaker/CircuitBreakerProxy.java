package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.core.functions.CheckedSupplier;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Objects;

public class CircuitBreakerProxy implements InvocationHandler {

    private final Object target;
    private final String metricPrefix;
    private final Class<?> targetInterface;
    private TLCircuitBreaker circuitBreaker;
    private final MetricRegistry metricRegistry;

    /**
     * Create a new circuit breaker proxy object.
     *
     * @param target          - Proxy target (implementation object)
     * @param targetInterface - Proxy interface
     * @param <T>             - Proxy interface type
     * @param metricName      - Root metric name
     * @return New proxy object
     */
    @SuppressWarnings("unchecked")
    public static <T> T newProxyInstance(T target, Class<T> targetInterface, String metricName) {
        return (T) Proxy.newProxyInstance(
                CircuitBreakerProxy.class.getClassLoader(),
                new Class[]{targetInterface},
                new CircuitBreakerProxy(target, targetInterface, metricName));
    }

    /**
     * Construct the circuit breaker.
     *
     * @param target          - Implementation class to be called by the proxy
     * @param targetInterface - Proxy interface
     * @param metricName      - Root metric name
     */
    CircuitBreakerProxy(Object target, Class<?> targetInterface, String metricName) {
        this.target = target;
        this.metricPrefix = "proxy." + metricName + ".";
        this.targetInterface = targetInterface;
        this.circuitBreaker = getCircuitBreaker(targetInterface);
        this.metricRegistry = ResourceCircuitBreakerRegistry.getInstance().getMetricRegistry();
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        if (circuitBreaker.isClosed()) {
            circuitBreaker = getCircuitBreaker(targetInterface);
        }

        Timer.Sample sample = metricRegistry.isInitialised()
                ? Timer.start()
                : null;
        Class<?> returnType = method.getReturnType();
        if (returnType.isAssignableFrom(Single.class)) {
            return executeSingle(method, args, sample)
                    .onErrorResumeNext(ex -> Single.error(mapException(ex)));

        } else if (returnType.isAssignableFrom(Maybe.class)) {
            return executeMaybe(method, args, sample)
                    .onErrorResumeNext(ex -> {
                        return Maybe.error(mapException(ex));
                    });

        } else if (returnType.isAssignableFrom(Completable.class)) {
            return executeCompletable(method, args, sample)
                    .onErrorResumeNext(ex -> Completable.error(mapException(ex)));

        } else if (returnType.isAssignableFrom(Try.class)) {
            CheckedSupplier<?> supplier = circuitBreaker.decorateCheckedSupplier(() -> {
                try {
                    return ((Try<?>) method.invoke(target, args)).get();
                } catch (Try.NonFatalException ex) {
                    throw ex.getCause();
                }
            });

            return Try.of(supplier::get)
                    .map(Try::success)
                    .recover(ex -> Try.failure(mapException(ex)))
                    .get()
                    .onSuccess(ign -> recordTime(method, sample, null))
                    .onFailure(ex -> recordTime(method, sample, ex));

        } else {
            // Just proxy the call, don't apply the circuit breaker
            // For methods such as TLDBClient.createWriteBatch()
            try {
                return method.invoke(target, args);
            } catch (Exception ex) {
                if (ex instanceof InvocationTargetException) {
                    throw ex.getCause();
                }
                throw ex;
            }
        }
    }

    private Single<?> executeSingle(Method method, Object[] args, Timer.Sample sample) {
        return circuitBreaker.executeSingle(() -> {
            try {
                return (Single<?>) method.invoke(target, args);
            } catch (Throwable ex) {
                return Single.error(ex);
            }
        }).doOnEvent((ign, ex) -> recordTime(method, sample, ex));
    }

    private Maybe<?> executeMaybe(Method method, Object[] args, Timer.Sample sample) {
        return circuitBreaker.executeMaybe(() -> {
            try {
                return (Maybe<?>) method.invoke(target, args);
            } catch (Throwable ex) {
                return Maybe.error(ex);
            }
        }).doOnEvent((ign, ex) -> recordTime(method, sample, ex));
    }

    private Completable executeCompletable(Method method, Object[] args, Timer.Sample sample) {
        return circuitBreaker.executeCompletable(() -> {
            try {
                return (Completable) method.invoke(target, args);
            } catch (Throwable ex) {
                return Completable.error(ex);
            }
        }).doOnEvent(ex -> recordTime(method, sample, ex));
    }

    private void recordTime(Method method, Timer.Sample sample, Throwable ex) {
        if (metricRegistry.isInitialised()) {
            String methodName = method.getName();
            Map<String, String> tags = Map.of(
                    "target", target.getClass().getName(),
                    "method", methodName,
                    "isSuccess", String.valueOf(Objects.isNull(ex)));
            Timer timer = metricRegistry.timer(metricPrefix + methodName.toLowerCase(), tags);
            sample.stop(timer);
        }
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

    private static TLCircuitBreaker getCircuitBreaker(Class<?> targetInterface) {
        return ResourceCircuitBreakerRegistry.getInstance().getCircuitBreaker(targetInterface);
    }
}
