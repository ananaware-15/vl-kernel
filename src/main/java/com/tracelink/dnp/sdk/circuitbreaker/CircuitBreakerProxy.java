package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CircuitBreakerProxy implements InvocationHandler {

    private static final Pattern DISPLAY_NAME_PATTERN = Pattern.compile("(\\w+)(Client(Rx)?)");
    private final Object target;
    private final ContextLogger logger;
    private final String displayName;
    private final TLCircuitBreaker circuitBreaker;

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

        String name = targetInterface.getSimpleName();
        Matcher matcher = DISPLAY_NAME_PATTERN.matcher(name);
        this.displayName = matcher.find() ? matcher.group(1) : name;

        CircuitBreakerRegistry registry = ModuleCollection.getItem(moduleContext, CircuitBreakerRegistry.class);
        this.circuitBreaker = registry.getCircuitBreaker(targetInterface);
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        logger.trace("Invoking {} proxy for method {}", displayName, method.getName());

        Class<?> returnType = method.getReturnType();
        if (returnType.isAssignableFrom(Single.class)) {
            return Single.just(proxy)
                    .flatMap(p -> (Single<?>) method.invoke(target, args))
                    .compose(circuitBreaker.circuitBreakerOperator())
                    .onErrorResumeNext(ex -> Single.error(mapException(ex)));

        } else if (returnType.isAssignableFrom(Maybe.class)) {
            return Maybe.just(proxy)
                    .flatMap(p -> (Maybe<?>) method.invoke(target, args))
                    .compose(circuitBreaker.circuitBreakerOperator())
                    .onErrorResumeNext(ex -> {
                        return Maybe.error(mapException(ex));
                    });

        } else if (returnType.isAssignableFrom(Completable.class)) {
            return Completable.complete()
                    .andThen(Completable.defer(() -> (Completable) method.invoke(target, args)))
                    .compose(circuitBreaker.circuitBreakerOperator())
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
        String msg = "Circuit breaker open for resource [" + displayName + "]";
        return new ServiceTemporaryUnavailableException(msg, ex);
    }

    private DnpException res4jExceptionToDnpException(RequestNotPermitted ex) {
        String msg = "Rate limiter in effect for resource [" + displayName + "]";
        return new ServiceTemporaryUnavailableException(msg, ex);
    }
}
