package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.polyglot.AbstractPolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.CancellationTokenSource;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutorBuilder;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.utils.functional.Try;
import hu.akarnokd.rxjava2.interop.SingleInterop;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;

import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;

public class JavaScriptExecutor extends AbstractPolyglotExecutor implements PolyglotExecutor {

    public JavaScriptExecutor(PolyglotExecutorBuilder builder) {
        super(Language.JavaScript, builder);
    }

    @Override
    protected Single<String> execute(PolyglotContext context,
                                     PolyglotSource source,
                                     String functionName,
                                     Object... functionArgs) {

        final CompletableFuture<String> future = new CompletableFuture<>();
        CancellationTokenSource.setToken(new JavaScriptCancellationToken(future));

        ProxyExecutable onResolve = onResolveArguments -> {
            Value arg = onResolveArguments[0];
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

        Timer.Sample sample = Timer.start();
        context.enter();
        context.execute(source, functionName, functionArgs)
                .andThen(value -> {
                    if (value.hasMember("then")) {
                        value.invokeMember("then", onResolve, onReject);
                    } else {
                        onResolve.execute(value);
                    }
                })
                .recoverWith(ex -> {
                    Throwable throwable = Try.of(() -> ex)
                            .filter(th -> th instanceof PolyglotException)
                            .map(PolyglotException.class::cast)
                            .filter(PolyglotException::isGuestException)
                            .map(PolyglotException::getGuestObject)
                            .flatMap(JavaScriptExecutor::getException)
                            .getOrElseGet(ign -> ex);

                    return Try.failure(throwable);
                })
                .onFailure(future::completeExceptionally)
                .andFinally(context::leave)
                .andFinally(() -> {
                    Map<String, String> tags = Map.of(
                            "source", source.getName(),
                            "language", source.getLanguage().name());
                    Timer timer = metricRegistry.timer(METRIC_PREFIX + "js.execute", tags);
                    sample.stop(timer);

                    CancellationTokenSource.removeToken();
                });

        return SingleInterop.fromFuture(future);
    }

    private static Try<String> getReturnValue(Value arg) {
        return Try.ofNullable(arg)
                .filter(val -> !val.isNull())
                .flatMap(val -> {
                    if (val.isString()) {
                        return Try.of(val::asString);
                    } else if (val.isBoolean()) {
                        return Try.of(() -> String.valueOf(val.asBoolean()));
                    } else if (val.isNumber()) {
                        return Try.of(() -> String.valueOf(val.asLong()));
                    }
                    return Try.of(() -> val.as(Map.class)).map(TLJsonObject::of).map(TLJsonObject::toString);
                })
                .recoverWith(ex -> ex instanceof NoSuchElementException
                        ? Try.failure(new UnsupportedOperationException(
                        "No data returned, is the handler missing a return statement?"))
                        : Try.failure(ex));
    }

    private static Try<Throwable> getException(Value arg) {
        return Try.of(() -> {
            if (arg.isException()) {
                return JavaScriptErrorUtils.jsErrorToException(arg);
            } else {
                return Try.of(arg::asString)
                        .map(JavaScriptExecutor::createJSError)
                        .getOrElseGet(ex -> createJSError("JavaScript unknown error"))
                        .toThrowable();
            }
        });
    }

    private static JavaScriptError createJSError(String message) {
        return JavaScriptError.fromException(createError(message));
    }

    private static DnpException createError(String message) {
        return new BadRequestException(message);
    }
}
