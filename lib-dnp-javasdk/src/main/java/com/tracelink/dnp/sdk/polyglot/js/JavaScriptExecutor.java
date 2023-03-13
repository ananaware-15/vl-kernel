package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.sdk.polyglot.AbstractPolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;

import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;

public class JavaScriptExecutor extends AbstractPolyglotExecutor implements PolyglotExecutor {

    @Override
    protected Try<Value> execute(CompletableFuture<String> future,
                                 PolyglotContext context,
                                 PolyglotSource source,
                                 String functionName,
                                 Object... functionArgs) {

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

        context.enter();
        return context.execute(source, functionName, functionArgs)
                .andThen(value -> {
                    if (value.hasMember("then")) {
                        value.invokeMember("then", onResolve, onReject);
                    } else {
                        onResolve.execute(value);
                    }
                })
                .andFinally(context::leave);
    }

    private static Try<String> getReturnValue(Value arg) {
        return Try.ofNullable(arg)
                .filter(val -> !val.isNull())
                .flatMap(val -> {
                    if (val.isString()) {
                        return Try.of(val::asString);
                    }
                    return Try.of(() -> val.as(Map.class)).flatMap(Json::encode);
                })
                .recoverWith(ex -> ex instanceof NoSuchElementException
                        ? Try.failure(new UnsupportedOperationException(
                        "No data returned, is the handler missing a return statement?"))
                        : Try.failure(ex));
    }

    private static Try<Throwable> getException(Value arg) {
        return Try.of(() -> new Exception(arg.asString()));
    }
}
