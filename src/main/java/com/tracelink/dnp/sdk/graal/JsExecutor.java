package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.context.js.JsPromiseBase;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import hu.akarnokd.rxjava2.interop.SingleInterop;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;

import java.util.Arrays;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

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
     * @param funcName     the java script function name to be executed.
     * @param funcArgs     the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(Source sourceCode,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              DnpContextJs dnpContextJs,
                                              String funcName,
                                              Object... funcArgs) {
        return asyncExecute(sourceCode, contextPool, false, dnpContextJs, funcName, funcArgs);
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
    public static Single<String> asyncExecute(Source sourceCode,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              boolean forceReleaseContext,
                                              DnpContextJs dnpContextJs,
                                              String funcName,
                                              Object... funcArgs) {

        ContextLogger logger = dnpContextJs.log();
        JsWrapper jsWrapper = new JsWrapper();
        return contextPool.borrowObject(logger).toSingle()
                .doOnSuccess(dnpContextJs::init)
                .doOnSuccess(jsWrapper::init)
                .flatMap(ctxRef -> asyncExecute(logger, sourceCode, ctxRef.data(), funcName, wrap(jsWrapper, funcArgs))
                        .doOnEvent((val, ex) -> {
                            if (forceReleaseContext) {
                                // Loop until the object is fully released
                                boolean released;
                                do {
                                    released = ctxRef.release();
                                } while (!released);
                            } else {
                                ctxRef.release();
                            }
                        }));
    }

    /**
     * Executes a java script function of the source code asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param sourceCode  the javaScript source code to be executed.
     * @param contextPool the pool from where a graal context will be borrowed to initialize the dnpContextJs.
     *                    Once the execution is done the graal context will be returned to the pool.
     * @param logger      Context logger
     * @param funcName    the java script function name to be executed.
     * @param funcArgs    the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(Source sourceCode,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              ContextLogger logger,
                                              String funcName,
                                              Object... funcArgs) {
        return asyncExecute(sourceCode, contextPool, false, logger, funcName, funcArgs);
    }

    /**
     * Executes a java script function of the source code asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param sourceCode          the javaScript source code to be executed.
     * @param contextPool         the pool from where a graal context will be borrowed to initialize the dnpContextJs.
     *                            Once the execution is done the graal context will be returned to the pool.
     * @param forceReleaseContext forcibly release the graal context once execution completes
     * @param logger              Context logger
     * @param funcName            the java script function name to be executed.
     * @param funcArgs            the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(Source sourceCode,
                                              GenericReferencedObjectPool<GraalContext> contextPool,
                                              boolean forceReleaseContext,
                                              ContextLogger logger,
                                              String funcName,
                                              Object... funcArgs) {

        JsWrapper jsWrapper = new JsWrapper();
        return contextPool.borrowObject(logger).toSingle()
                .doOnSuccess(jsWrapper::init)
                .flatMap(ctxRef -> asyncExecute(logger, sourceCode, ctxRef.data(), funcName, wrap(jsWrapper, funcArgs))
                        .doOnEvent((val, ex) -> {
                            if (forceReleaseContext) {
                                // Loop until the object is fully released
                                boolean released;
                                do {
                                    released = ctxRef.release();
                                } while (!released);
                            } else {
                                ctxRef.release();
                            }
                        }));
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
                                               Source sourceCode,
                                               GraalContext context,
                                               String funcName,
                                               Object... funcArgs) {
        final CompletableFuture<String> future = new CompletableFuture<>();

        var singleRes =
                Single.fromCallable(() -> execute(future, logger, sourceCode, context, funcName, funcArgs)
                        .onFailure(future::completeExceptionally))
                        .subscribe();

        return SingleInterop.fromFuture(future)
                .doFinally(singleRes::dispose);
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
                                      Source sourceCode,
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

    private static Object[] wrap(JsWrapper jsWrapper, Object... funcArgs) {
        return Arrays.stream(funcArgs)
                .map(obj -> obj instanceof DnpContextJs ? obj : jsWrapper.wrapForJavaScript(obj))
                .toArray();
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
            // Map host exceptions to js error
            if (arg.isException()) {
                return arg.asHostObject();
            }

            // See if it is a JavaScript Error
            if (arg.hasMember("name") && arg.hasMember("message")) {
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
