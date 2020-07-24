package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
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
    public Try<Value> execute(DnpContextJs dnpContextJs,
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
    public Single<String> asyncExecute(DnpContextJs dnpContextJs,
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
    public Single<String> asyncExecute(Context context, String funcName, Object... funcArgs) {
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
    public CompletableFuture<String> asyncExecuteAsFuture(Context context, String funcName, Object... funcArgs) {
        final CompletableFuture<String> future = new CompletableFuture<>();

        ProxyExecutable onResolve = onResoleArguments -> {
            Value arg = onResoleArguments[0];
            if (arg.isNull()) {
                future.completeExceptionally(getJsError("Invalid JavaScript handler, return missing").toThrowable());
            } else {
                String json = arg.as(JsonObject.class).encode();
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

    private JsError getJsError(String message) {
        return new JsError(new InternalServerErrorException(message));
    }
}
