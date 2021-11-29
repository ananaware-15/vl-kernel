package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.RequestTimeoutException;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.context.js.JsPromiseBase;
import com.tracelink.dnp.sdk.mpf.message.MPFContextJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import hu.akarnokd.rxjava2.interop.SingleInterop;
import io.reactivex.Single;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.MapUtils;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;

import java.util.Arrays;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class JsExecutor {

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param sourceCode   the javaScript source code to be executed.
     * @param contextPool  the pool from where a graal context will be borrowed to initialize the dnpContextJs.
     *                     Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                     Before executing the DnpContextJs will be initialized with a graal context
     *                     from graalContextPool.
     * @param timeoutMs    operation timeout.
     * @param funcName     the java script function name to be executed.
     * @param funcArgs     the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(GraalSource sourceCode,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              DnpContextJs dnpContextJs,
                                              long timeoutMs,
                                              String funcName,
                                              Object... funcArgs) {
        return asyncExecute(sourceCode, contextPool, false, dnpContextJs, timeoutMs, funcName, funcArgs);
    }

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param sourceCode          the javaScript source code to be executed.
     * @param contextPool         the pool from where a graal context will be borrowed to initialize the dnpContextJs.
     *                            Once the execution is done the graal context will be returned to the pool.
     * @param forceReleaseContext forcibly release the graal context once execution completes
     * @param dnpContextJs        the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                            Before executing the DnpContextJs will be initialized with a graal context
     *                            from graalContextPool.
     * @param funcName            the java script function name to be executed.
     * @param funcArgs            the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(GraalSource sourceCode,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              boolean forceReleaseContext,
                                              DnpContextJs dnpContextJs,
                                              String funcName,
                                              Object... funcArgs) {
        return asyncExecute(sourceCode, contextPool, forceReleaseContext, dnpContextJs, 0L, funcName, funcArgs);
    }

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param source              the javaScript source code to be executed.
     * @param contextPool         the pool from where a graal context will be borrowed to initialize the dnpContextJs.
     *                            Once the execution is done the graal context will be returned to the pool.
     * @param forceReleaseContext forcibly release the graal context once execution completes
     * @param dnpContextJs        the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                            Before executing the DnpContextJs will be initialized with a graal context
     *                            from graalContextPool.
     * @param timeoutMs           operation timeout.
     * @param funcName            the java script function name to be executed.
     * @param funcArgs            the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(GraalSource source,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              boolean forceReleaseContext,
                                              DnpContextJs dnpContextJs,
                                              long timeoutMs,
                                              String funcName,
                                              Object... funcArgs) {

        ContextLogger logger = dnpContextJs.log();
        long startTime = System.currentTimeMillis();
        return contextPool.borrowObject(logger).toSingle()
                .doOnSuccess(dnpContextJs::init)
                .flatMap(ctxRef ->
                        asyncExecute(logger, source, ctxRef.data(), timeoutMs, funcName, wrap(ctxRef.data(), funcArgs))
                                .doOnEvent((val, ex) -> {
                                    logger.info("BUGBUG doOnEvent {} {}, timeout {}, took {}, err? {}",
                                            funcName,
                                            ctxRef.data().hashCode(),
                                            timeoutMs,
                                            System.currentTimeMillis() - startTime,
                                            ex != null);
                                    if (forceReleaseContext || (ex instanceof TimeoutException)) {
                                        ctxRef.forceRelease(ex instanceof TimeoutException);
                                    } else {
                                        ctxRef.release();
                                    }
                                }))
                .onErrorResumeNext(ex -> ex instanceof TimeoutException
                        ? Single.error(new RequestTimeoutException("Timeout executing " + funcName, ex))
                        : Single.error(ex));
    }

    /**
     * Executes a java script function of the source code of this entity asynchronously.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param sourceCode the javaScript source code to be executed.
     * @param context    the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName   the java script function name to be executed.
     * @param funcArgs   the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    private static Single<String> asyncExecute(ContextLogger logger,
                                               GraalSource sourceCode,
                                               GraalContext context,
                                               long timeoutMs,
                                               String funcName,
                                               Object... funcArgs) {
        final CompletableFuture<String> future = new CompletableFuture<>();

        var execute = Single.fromCallable(() ->
                execute(future, logger, sourceCode, context, funcName, funcArgs)
                        .onFailure(future::completeExceptionally));
        if (timeoutMs > 0) {
            execute = execute.timeout(timeoutMs, TimeUnit.MILLISECONDS);
        }
        var singleRes = execute
                .doOnError(ex -> logger.info("BUGBUG execute error {}", context.hashCode()))
                .subscribeOn(Schedulers.io())
                .subscribe(Functions.emptyConsumer(), future::completeExceptionally);

        return SingleInterop.fromFuture(future)
                .doOnSuccess(res -> logger.info("BUGBUG execute success {}", context.hashCode()))
                .doOnError(ex -> logger.info("BUGBUG execute failed {}", context.hashCode()))
                .doOnEvent((ign, ex) -> singleRes.dispose());
    }

    /**
     * Executes a java script function of the source code of this entity synchronously.
     *
     * @param sourceCode the javaScript source code to be executed.
     * @param context    the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName   the java script function name to be executed.
     * @param funcArgs   the java script args of the function to be executed.
     * @return returns a Try with graal Value of the execution result.
     */
    private static Try<Value> execute(CompletableFuture<String> future,
                                      ContextLogger logger,
                                      GraalSource sourceCode,
                                      GraalContext context,
                                      String funcName,
                                      Object... funcArgs) {

        ProxyExecutable onResolve = onResoleArguments -> {
            Value arg = onResoleArguments[0];
            getReturnValue(arg)
                    .onSuccess(future::complete)
                    .onFailure(future::completeExceptionally);
            return null;
        };

        ProxyExecutable onReject = onRejectArguments -> {
            Value arg = onRejectArguments[0];
            getException(arg)
                    .onSuccess(future::completeExceptionally)
                    .onFailure(future::completeExceptionally);
            return null;
        };

        return Try.of(() -> {
            context.enter();
            Value mainFile = context.eval(sourceCode);//this is evaluated the first time then it is used from cache.
            Optional<Value> jsFunction = Optional.ofNullable(mainFile.getMember(funcName));

            if (jsFunction.isPresent()) {
                return jsFunction.get().execute(funcArgs);
            } else {
                throw new UnsupportedOperationException("Unable to find JavaScript function: " + funcName);
            }
        }).andThen(value -> {
            if (value.hasMember("then")) {
                value.invokeMember("then", onResolve, onReject);
            } else {
                onResolve.execute(value);
            }
        }).recoverWith(ex -> {
            Throwable throwable = Try.of(() -> ex)
                    .filter(th -> th instanceof PolyglotException)
                    .map(PolyglotException.class::cast)
                    .filter(PolyglotException::isGuestException)
                    .map(PolyglotException::getGuestObject)
                    .flatMap(JsExecutor::getException)
                    .getOrElseGet(ign -> ex);

            return Try.failure(throwable);
        }).andFinally(context::leave);
    }

    private static Object[] wrap(GraalContext context, Object... funcArgs) {
        context.enter();
        try {
            JsWrapper jsWrapper = new JsWrapper();

            return Arrays.stream(funcArgs)
                    .map(obj -> wrapObject(jsWrapper, obj))
                    .toArray();
        } finally {
            context.leave();
        }
    }

    private static Object wrapObject(JsWrapper jsWrapper, Object obj) {
        if (Objects.isNull(obj)) {
            return null;
        } else if (obj instanceof DnpContextJs || obj instanceof MPFContextJs) {
            return obj;
        } else {
            return jsWrapper.wrapForJavaScript(obj);
        }
    }

    /**
     * Get JavaScript return object and convert to JSON string.
     *
     * @param arg Value returned by JavaScript event handler
     * @return JS return value as JSON string
     */
    private static Try<String> getReturnValue(Value arg) {
        return Try.ofNullable(arg)
                .filter(x -> !x.isNull())
                .filter(Value::isString)
                .map(Value::asString)
                .recoverWith(ex -> getReturnValueMap(arg));
    }

    private static Try<String> getReturnValueMap(Value arg) {
        return Try.ofNullable(arg)
                .filter(x -> !x.isNull())
                .map(x -> x.as(Map.class))
                .filter(MapUtils::isNotEmpty)
                .flatMap(Json::encode)
                .recoverWith(ex -> ex instanceof NoSuchElementException
                        ? Try.failure(new UnsupportedOperationException(
                        "No data returned, is the handler missing a return statement?"))
                        : Try.failure(ex));
    }

    /**
     * Get JavaScript exception and convert to Throwable.
     *
     * @param arg Exception thrown by JavaScript
     * @return JS exception as Throwable
     */
    private static Try<Throwable> getException(Value arg) {
        return Try.ofNullable(arg)
                .flatMap(JsExecutor::getReturnValue)
                .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT))
                .map(JsError::fromMap)
                .filter(err -> JsPromiseBase.SIG.equals(err.getId()))
                .map(JsError::toThrowable)
                .recoverWith(ex -> getJavaScriptError(arg));
    }

    /**
     * Convert JS Error to Throwable.
     *
     * @param arg JS Error
     * @return JS error as throwable
     */
    private static Try<Throwable> getJavaScriptError(Value arg) {
        return Try.of(() -> {
            if (arg.isException()) {
                return JsUtils.jsErrorToException(arg);
            } else {
                return Try.of(arg::asString)
                        .map(JsExecutor::genJsError)
                        .getOrElseGet(ex -> genJsError("JavaScript unknown error"))
                        .toThrowable();
            }
        });
    }

    private static JsError genJsError(String msg) {
        return new JsError(genError(msg));
    }

    private static DnpException genError(String message) {
        return new BadRequestException(message);
    }
}
