package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Lists;
import com.oracle.truffle.js.runtime.JSErrorType;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.context.js.JsPromiseBase;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

public class JsExecutor {

    private static final ErrorHandlingUtils ERROR_HANDLING_UTILS = new ErrorHandlingUtils();

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity synchronously.
     * When the execution is done the graal context is returned to the pool.
     *
     * @param sourceCode       the javaScript source code to be executed.
     * @param graalContextPool the GraalContextPool from where a graal context will be borrowed to initialize the
     *                         dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs     the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                         Before executing the DnpContextJs will be initialized with a graal context
     *                         from graalContextPool.
     * @param funcName         the java script function name to be executed.
     * @param funcArgs         the java script args of the function to be executed.
     * @return returns a Try with JSON String value of the execution result.
     */
    public static Try<String> execute(Source sourceCode,
                                      GraalContextPool graalContextPool,
                                      DnpContextJs dnpContextJs,
                                      String funcName,
                                      Object... funcArgs) {
        return Try.of(() -> asyncExecute(sourceCode, graalContextPool, dnpContextJs, funcName, funcArgs).blockingGet())
                .mapException(ex -> (ex instanceof UnsupportedOperationException || Objects.isNull(ex.getCause()))
                                    ? ex
                                    : ex.getCause());
    }

    /**
     * Executes a java script function of the source code synchronously.
     * When the execution is done the graal context is returned to the pool.
     *
     * @param sourceCode       the javaScript source code to be executed.
     * @param graalContextPool the GraalContextPool from where a graal context will be borrowed to initialize the
     *                         dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param funcName         the java script function name to be executed.
     * @param funcArgs         the java script args of the function to be executed.
     * @return returns a Try with JSON String value of the execution result.
     */
    public static Try<String> execute(Source sourceCode,
                                      GraalContextPool graalContextPool,
                                      String funcName,
                                      Object... funcArgs) {
        return Try.of(() -> asyncExecute(sourceCode, graalContextPool, funcName, funcArgs).blockingGet())
                .mapException(ex -> (ex instanceof UnsupportedOperationException || Objects.isNull(ex.getCause()))
                                    ? ex
                                    : ex.getCause());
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
    private static Try<Value> execute(Source sourceCode, GraalContext context, String funcName, Object... funcArgs) {
        return Try.of(() -> {
            context.eval(sourceCode);//this is evaluated the first time then it is used from cache.
            Value jsBinding = context.getBindings(JsUtils.LANG);
            Optional<Value> jsFunction = Optional.ofNullable(jsBinding.getMember(funcName));
            if (jsFunction.isEmpty()) {
                jsFunction = Optional.ofNullable(jsBinding.getMember("exports")).map(val -> val.getMember(funcName));
            }

            if (jsFunction.isPresent()) {
                return jsFunction.get().execute(funcArgs);
            } else {
                throw new UnsupportedOperationException("Unable to find JavaScript function: " + funcName);
            }
        }).recoverWith(ex -> {
            Throwable throwable = ex;
            if (ex instanceof PolyglotException) {
                // If this is a JavaScript Error the exception message will be "ErrorName: Message"
                List<String> exParts = Try.ofNullable(ex.getMessage())
                        .filter(msg -> msg.contains(":"))
                        .map(msg -> {
                            int idx = msg.indexOf(":");
                            String name = msg.substring(0, idx).trim();
                            String message = msg.substring(idx + 1).trim();
                            return Lists.newArrayList(name, message);
                        })
                        .getOrElseGet(ex1 -> new ArrayList<>());

                if (CollectionUtils.isNotEmpty(exParts)) {
                    Try.ofNullable(ex.getStackTrace())
                            .filter(trace -> trace.length > 0)
                            .map(trace -> trace[0])
                            .map(StackTraceElement::toString)
                            .onSuccess(str -> exParts.add("at " + str));

                    throwable = getJsError(exParts)
                            .map(JsError::toThrowable)
                            .getOrElseGet(ex1 -> ex);
                }
            }

            return Try.failure(throwable);
        });
    }

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param sourceCode       the javaScript source code to be executed.
     * @param graalContextPool the GraalContextPool from where a graal context will be borrowed to initialize the
     *                         dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs     the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                         Before executing the DnpContextJs will be initialized with a graal context
     *                         from graalContextPool.
     * @param funcName         the java script function name to be executed.
     * @param funcArgs         the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(Source sourceCode,
                                              GraalContextPool graalContextPool,
                                              DnpContextJs dnpContextJs,
                                              String funcName,
                                              Object... funcArgs) {
        return graalContextPool.borrowContext()
                .onFailure(ex -> graalContextPool.logInfo(dnpContextJs.log()))
                .map(dnpContextJs::init)
                .toSingle()
                .observeOn(Schedulers.io())
                .flatMap(jsctx -> asyncExecute(sourceCode, jsctx.getContext(), funcName, funcArgs))
                .doFinally(() -> graalContextPool.returnContext(dnpContextJs.getContext()));
    }

    /**
     * Executes a java script function of the source code asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param sourceCode       the javaScript source code to be executed.
     * @param graalContextPool the GraalContextPool from where a graal context will be borrowed to initialize the
     *                         dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param funcName         the java script function name to be executed.
     * @param funcArgs         the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public static Single<String> asyncExecute(Source sourceCode,
                                              GraalContextPool graalContextPool,
                                              String funcName,
                                              Object... funcArgs) {
        final AtomicReference<GraalContext> graalContextHolder = new AtomicReference<>();
        return graalContextPool.borrowContext()
                .peek(graalContextHolder::set)
                .toSingle()
                .observeOn(Schedulers.io())
                .flatMap(graalCtx -> asyncExecute(sourceCode, graalCtx, funcName, funcArgs))
                .doFinally(() -> {
                    if (Objects.nonNull(graalContextHolder.get())) {
                        graalContextPool.returnContext(graalContextHolder.get());
                    }
                });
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
    private static Single<String> asyncExecute(Source sourceCode,
                                               GraalContext context,
                                               String funcName,
                                               Object... funcArgs) {
        return RxUtils.fromFuture(asyncExecuteAsFuture(sourceCode, context, funcName, funcArgs));
    }

    /**
     * Executes a java script function of the source code of this entity asynchronously.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param sourceCode the javaScript source code to be executed.
     * @param context    the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName   the java script function name to be executed.
     * @param funcArgs   the java script args of the function to be executed.
     * @return a CompletableFuture with graal Value as a String of the execution result.
     */
    private static CompletableFuture<String> asyncExecuteAsFuture(Source sourceCode,
                                                                  GraalContext context,
                                                                  String funcName,
                                                                  Object... funcArgs) {
        final CompletableFuture<String> future = new CompletableFuture<>();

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

        execute(sourceCode, context, funcName, funcArgs)
                .andThen(value -> {
                    if (value.hasMember("then")) {
                        value.invokeMember("then", onResolve, onReject);
                    } else {
                        onResolve.execute(value);
                    }
                })
                .onFailure(future::completeExceptionally);
        return future;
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
                                   ? Try.failure(new UnsupportedOperationException("No data returned"))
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

            JsError jsError = null;

            // See if it is a JavaScript Error
            if (arg.hasMember("name") && arg.hasMember("message")) {
                String name = arg.getMember("name").asString();
                String message = arg.getMember("message").asString();
                String stack = Try.ofNullable(arg.getMember("stack"))
                        .mapTry(Value::asString)
                        .map(st -> st.split("\n"))
                        .map((Function<String[], List<String>>) Lists::newArrayList)
                        .map(list -> {
                            list.remove(0);
                            list = list.stream().map(String::trim).collect(Collectors.toList());
                            return String.join("\t", list);
                        })
                        .getOrElseGet(th -> "");

                // If "name" is a JSErrorType then this is a JavaScript error
                jsError = getJsError(name, message, stack).getOrElseGet(th -> null);
            }

            if (jsError == null) {
                jsError = Try.of(arg::asString)
                        .map(JsExecutor::genJsError)
                        .getOrElseGet(ex -> genJsError("JavaScript unknown error"));
            }

            return jsError.toThrowable();
        });
    }

    private static Try<JsError> getJsError(List<String> parts) {
        String name = parts.get(0);
        String message = (parts.size() > 1) ? parts.get(1) : "";
        String stack = (parts.size() > 2) ? parts.get(2) : "";
        return getJsError(name, message, stack);
    }

    private static Try<JsError> getJsError(String name, String message, String stack) {
        return ERROR_HANDLING_UTILS.mapException(name, message)
                .map(JsError::new)
                .recoverWith(ex -> Try.of(() -> JSErrorType.valueOf(name))
                        .map(err -> "JavaScript error '" + name + ": " + message + "' " + stack)
                        .map(JsExecutor::genJsError));
    }

    private static JsError genJsError(String msg) {
        return new JsError(genError(msg));
    }

    private static DnpException genError(String message) {
        return new BadRequestException(message);
    }
}
