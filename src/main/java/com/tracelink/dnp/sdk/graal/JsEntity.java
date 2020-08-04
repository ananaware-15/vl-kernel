package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Lists;
import com.oracle.truffle.js.runtime.JSErrorType;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

public class JsEntity {
    private final String sourceCodeLocation;
    private Source sourceCode;

    /**
     * @param sourceCodeLocation the location of java script source code.
     */
    public JsEntity(String sourceCodeLocation) {
        this.sourceCodeLocation = sourceCodeLocation;
        Try.run(this::reloadSourceFile).orElseThrow(RuntimeException::new);
    }

    /**
     * @throws IOException if the sourceCodeLocation file cannot be found or read.
     */
    public final void reloadSourceFile() throws IOException {
        this.sourceCode = Source.newBuilder(JsUtils.LANG,
                Files.readString(Paths.get(this.sourceCodeLocation)),
                this.sourceCodeLocation)
                .build();
    }

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity synchronously.
     * When the execution is done the graal context is returned to the pool.
     *
     * @param graalContextPool the GraalContextPool from where a graal context will be borrowed to initialize the
     *                         dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs     the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                         Before executing the DnpContextJs will be initialized with a graal context
     *                         from graalContextPool.
     * @param funcName         the java script function name to be executed.
     * @param funcArgs         the java script args of the function to be executed.
     * @return returns a Try with graal Value of the execution result.
     */
    public Try<Value> execute(GraalContextPool graalContextPool,
                              DnpContextJs dnpContextJs,
                              String funcName,
                              Object... funcArgs) {
        return graalContextPool.borrowContext()
                .map(dnpContextJs::init)
                .flatMap(jsctx -> execute(jsctx, funcName, funcArgs))
                .andFinally(() -> graalContextPool.returnContext(dnpContextJs.getContext()));
    }

    /**
     * Executes a java script function of the source code of this entity synchronously.
     *
     * @param dnpContextJs the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                     This method expects that the DnpContextJs is already initialized with a graal context.
     * @param funcName     the java script function name to be executed.
     * @param funcArgs     the java script args of the function to be executed.
     * @return returns a Try with graal Value of the execution result.
     */
    private Try<Value> execute(DnpContextJs dnpContextJs,
                               String funcName,
                               Object... funcArgs) {
        return Try.ofNullable(dnpContextJs.getContext())
                .flatMap(gctx -> execute(gctx, funcName, funcArgs));
    }

    /**
     * Executes a java script function of the source code of this entity synchronously.
     *
     * @param context  the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName the java script function name to be executed.
     * @param funcArgs the java script args of the function to be executed.
     * @return returns a Try with graal Value of the execution result.
     */
    private Try<Value> execute(Context context, String funcName, Object... funcArgs) {
        return Try.of(() -> {
            context.eval(sourceCode);//this is evaluated the first time then it is used from cache.
            Value jsBinding = context.getBindings(JsUtils.LANG);
            if (jsBinding.hasMember(funcName)) {
                Value jsFunction = jsBinding.getMember(funcName);
                return jsFunction.execute(funcArgs);
            } else {
                throw new UnsupportedOperationException(funcName);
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
     * @param graalContextPool the GraalContextPool from where a graal context will be borrowed to initialize the
     *                         dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs     the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                         Before executing the DnpContextJs will be initialized with a graal context
     *                         from graalContextPool.
     * @param funcName         the java script function name to be executed.
     * @param funcArgs         the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public Single<String> asyncExecute(GraalContextPool graalContextPool,
                                       DnpContextJs dnpContextJs,
                                       String funcName,
                                       Object... funcArgs) {
        return graalContextPool.borrowContext()
                .map(dnpContextJs::init)
                .toSingle()
                .flatMap(jsctx -> asyncExecute(jsctx, funcName, funcArgs))
                .doFinally(() -> graalContextPool.returnContext(dnpContextJs.getContext()));
    }

    /**
     * Executes a java script function of the source code of this entity asynchronously.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param dnpContextJs the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                     This method expects that the DnpContextJs is already initialized with a graal context.
     * @param funcName     the java script function name to be executed.
     * @param funcArgs     the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    private Single<String> asyncExecute(DnpContextJs dnpContextJs,
                                        String funcName,
                                        Object... funcArgs) {
        return Single.just(dnpContextJs.getContext())
                .flatMap(gctx -> asyncExecute(gctx, funcName, funcArgs));
    }

    /**
     * Executes a java script function of the source code of this entity asynchronously.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param context  the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName the java script function name to be executed.
     * @param funcArgs the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    private Single<String> asyncExecute(Context context, String funcName, Object... funcArgs) {
        return RxUtils.fromFuture(asyncExecuteAsFuture(context, funcName, funcArgs));
    }

    /**
     * Executes a java script function of the source code of this entity asynchronously.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param context  the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName the java script function name to be executed.
     * @param funcArgs the java script args of the function to be executed.
     * @return a CompletableFuture with graal Value as a String of the execution result.
     */
    private CompletableFuture<String> asyncExecuteAsFuture(Context context, String funcName, Object... funcArgs) {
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

        execute(context, funcName, funcArgs)
                .andThen(promise -> promise.invokeMember("then", onResolve, onReject))
                .onFailure(future::completeExceptionally);
        return future;
    }

    /**
     * Get JavaScript return object and convert to JSON string.
     *
     * @param arg Value returned by JavaScript event handler
     * @return JS return value as JSON string
     */
    private Try<String> getReturnValue(Value arg) {
        return Try.ofNullable(arg)
                .filter(x -> !x.isNull())
                .map(x -> x.as(Map.class))
                .filter(MapUtils::isNotEmpty)
                .flatMap(Json::encode)
                .recoverWith(ex -> ex instanceof NoSuchElementException
                        ? Try.failure(genError("No data returned"))
                        : Try.failure(ex));
    }

    /**
     * Get JavaScript exception and convert to Throwable.
     *
     * @param arg Exception thrown by JavaScript
     * @return JS exception as Throwable
     */
    private Try<Throwable> getException(Value arg) {
        return Try.ofNullable(arg)
                .flatMap(this::getReturnValue)
                .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT))
                .map(map -> JsError.fromMap(map).toThrowable())
                .recoverWith(ex -> getJavaScriptError(arg));
    }

    /**
     * Convert JS Error to Throwable.
     *
     * @param arg JS Error
     * @return JS error as throwable
     */
    private Try<Throwable> getJavaScriptError(Value arg) {
        return Try.of(() -> {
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
                        .map(this::genJsError)
                        .getOrElseGet(ex -> genJsError("JavaScript unknown error"));
            }

            return jsError.toThrowable();
        });
    }

    private Try<JsError> getJsError(List<String> parts) {
        String name = parts.get(0);
        String message = (parts.size() > 1) ? parts.get(1) : "";
        String stack = (parts.size() > 2) ? parts.get(2) : "";
        return getJsError(name, message, stack);
    }

    private Try<JsError> getJsError(String name, String message, String stack) {
        return Try.of(() -> JSErrorType.valueOf(name))
                .map(err -> "JavaScript error '" + name + ": " + message + "' " + stack)
                .map(this::genJsError);
    }

    private JsError genJsError(String msg) {
        return new JsError(genError(msg));
    }

    private InternalServerErrorException genError(String message) {
        return new InternalServerErrorException(message);
    }
}
