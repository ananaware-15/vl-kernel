package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.context.js.JsPromiseBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextJs;
import com.tracelink.dnp.sdk.polyglot.DnpGuestContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutorBuilder;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import hu.akarnokd.rxjava2.interop.SingleInterop;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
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

public class JsExecutor implements PolyglotExecutor {

    public JsExecutor(PolyglotExecutorBuilder builder) {
    }

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param source       the javaScript source code to be executed.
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
    public static Single<String> asyncExecute(GraalSource source,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              DnpContextJs dnpContextJs,
                                              long timeoutMs,
                                              String funcName,
                                              Object... funcArgs) {
        return asyncExecute(source, contextPool, false, dnpContextJs, timeoutMs, funcName, funcArgs);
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
     * @param requestedTimeout    operation timeout.
     * @param funcName            the java script function name to be executed.
     * @param funcArgs            the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(GraalSource source,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              boolean forceReleaseContext,
                                              DnpContextJs dnpContextJs,
                                              long requestedTimeout,
                                              String funcName,
                                              Object... funcArgs) {

        long timeoutMs = (requestedTimeout <= 0)
                ? new JsConfigOptions(dnpContextJs.configuration().getConfigMap()).getExecuteTimeoutMs()
                : requestedTimeout;

        ContextLogger logger = dnpContextJs.log();
        logger.trace("JsExecutor [{}:{}] (timeout {} ms)", source.getName(), funcName, timeoutMs);
        return contextPool.borrowObject(logger).toSingle()
                .doOnSuccess(dnpContextJs::init)
                .flatMap(ctxRef ->
                        asyncExecute(logger, source, ctxRef.data(), timeoutMs, funcName, wrap(ctxRef.data(), funcArgs))
                                .doOnDispose(() -> ctxRef.forceRelease(true))
                                .doOnEvent((val, ex) -> {
                                    if (forceReleaseContext || (ex instanceof TimeoutException)) {
                                        ctxRef.forceRelease(ex instanceof TimeoutException);
                                    } else {
                                        ctxRef.release();
                                    }
                                }))
                .onErrorResumeNext(ex -> ex instanceof TimeoutException
                        ? Single.error(new TimeoutException(
                                "Timeout executing " + source.getSimpleName() + ":" + funcName))
                        : Single.error(ex));
    }

    /**
     * Executes a java script function of the source code of this entity asynchronously.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param source     the javaScript source code to be executed.
     * @param context    the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName   the java script function name to be executed.
     * @param funcArgs   the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    private static Single<String> asyncExecute(ContextLogger logger,
                                               GraalSource source,
                                               GraalContext context,
                                               long timeoutMs,
                                               String funcName,
                                               Object... funcArgs) {
        final CompletableFuture<String> future = new CompletableFuture<>();

        Disposable exec = Single.just(logger)
                .flatMap(log -> execute(future, logger, source, context, funcName, funcArgs).toSingle())
                .subscribeOn(Schedulers.io())
                .subscribe(Functions.emptyConsumer(), future::completeExceptionally);

        Single<String> result = SingleInterop.fromFuture(future);
        if (timeoutMs > 0) {
            result = result.timeout(timeoutMs, TimeUnit.MILLISECONDS);
        }

        return result
                .doOnDispose(exec::dispose)
                .doOnEvent((ign, ex) -> exec.dispose());
    }

    /**
     * Get a context from the pool and use it to execute the given source.
     *
     * @param contextPool         - Pool of polyglot contexts to use for execution
     * @param dnpContext          - DNP context
     * @param source              - Source to execute
     * @param timeoutMs           - Execution timeout
     * @param forceReleaseContext - Forcibly release the polyglot context once execution completes
     * @param functionName        - Name of function to execute
     * @param functionArgs        - Function arguments
     * @return Execution result as a String
     */
    @SuppressWarnings("unchecked")
    @Override
    public Single<String> execute(GenericReferencedObjectPool<? extends PolyglotContext> contextPool,
                                  DnpGuestContext dnpContext,
                                  PolyglotSource source,
                                  long timeoutMs,
                                  boolean forceReleaseContext,
                                  String functionName,
                                  Object... functionArgs) {
        return asyncExecute((GraalSource) source,
                (GenericReferencedObjectPool<GraalContext>) contextPool,
                (DnpContextJs) dnpContext,
                timeoutMs,
                functionName,
                functionArgs);
    }

    /**
     * Execute source via the context.
     *
     * @param context      - Polyglot context to use for execution
     * @param source       - Source to execute
     * @param logger       - Logger
     * @param timeoutMs    - Execution timeout
     * @param functionName - Name of function to execute
     * @param functionArgs - Function arguments
     * @return Execution result as a String
     */
    @Override
    public Single<String> execute(PolyglotContext context,
                                  PolyglotSource source,
                                  ContextLogger logger,
                                  long timeoutMs,
                                  String functionName,
                                  Object... functionArgs) {
        return asyncExecute(logger, (GraalSource) source, (GraalContext) context,
                timeoutMs, functionName, functionArgs);
    }

    /**
     * Executes a java script function of the source code of this entity synchronously.
     *
     * @param source     the javaScript source code to be executed.
     * @param context    the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName   the java script function name to be executed.
     * @param funcArgs   the java script args of the function to be executed.
     * @return returns a Try with graal Value of the execution result.
     */
    private static Try<Value> execute(CompletableFuture<String> future,
                                      ContextLogger logger,
                                      GraalSource source,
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
            Value mainFile = context.eval(source);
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
