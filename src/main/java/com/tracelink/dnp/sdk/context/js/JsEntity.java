package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.CompletableFuture;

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
                this.sourceCodeLocation).build();
    }

    /**
     * Executes a java script function of the source code of this entity synchronously.
     *
     * @param context  the graal context that will be used to evaluate java script junction and its arguments.
     * @param funcName the java script function name to be executed.
     * @param funcArgs the java script args of the function to be executed.
     * @return returns a Try with graal Value of the execution result.
     */
    public Try<Value> execute(Context context, String funcName, Object... funcArgs) {
        return Try.of(() -> {
            context.eval(sourceCode);//this is evaluated the first time then it is used from cache.
            Value jsBinding = context.getBindings(JsUtils.LANG);
            if (jsBinding.hasMember(funcName)) {
                Value jsFunction = jsBinding.getMember(funcName);
                return jsFunction.execute(funcArgs);
            } else {
                throw new UnsupportedOperationException(funcName);
            }
        });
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
    public CompletableFuture<String> asyncExecute(Context context, String funcName, Object... funcArgs) {
        final CompletableFuture<String> future = new CompletableFuture<>();

        ProxyExecutable onResolve = onResoleArguments -> {
            Value arg = onResoleArguments[0];
            if (arg.isNull()) {
                future.completeExceptionally(getJsError("Invalid JavaScript handler, return missing").toThrowable());
            } else {
                String json = arg.asString();
                future.complete(json);
            }
            return null;
        };

        ProxyExecutable onReject = onRejectArguments -> {
            Value arg = onRejectArguments[0];
            JsError error = arg.isNull()
                            ? getJsError("Invalid JavaScript handler, return error missing")
                            : arg.as(JsError.class);
            future.completeExceptionally(error.toThrowable());
            return null;
        };

        execute(context, funcName, funcArgs)
                .andThen(promise -> promise.invokeMember("then", onResolve, onReject))
                .onFailure(future::completeExceptionally);
        return future;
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
    public Single<String> asyncExecuteAsSingle(Context context, String funcName, Object... funcArgs) {
        return RxUtils.fromFuture(asyncExecute(context, funcName, funcArgs));
    }

    private JsError getJsError(String message) {
        return new JsError(new InternalServerErrorException(message));
    }
}
