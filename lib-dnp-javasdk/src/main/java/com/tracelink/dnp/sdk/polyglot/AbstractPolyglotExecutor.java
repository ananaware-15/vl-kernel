package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextJs;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.utils.functional.Try;
import hu.akarnokd.rxjava2.interop.SingleInterop;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import org.graalvm.polyglot.Value;

import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public abstract class AbstractPolyglotExecutor implements PolyglotExecutor {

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
    public Single<String> execute(PolyglotContext context,
                                  PolyglotSource source,
                                  ContextLogger logger,
                                  long timeoutMs,
                                  String functionName,
                                  Object... functionArgs) {

        logger.info("Begin execute");
        final CompletableFuture<String> future = new CompletableFuture<>();
        Object[] args = convertArgs(context, functionArgs);

        Disposable exec = Single.just(logger)
                .flatMap(log -> execute(future, context, source, functionName, args).toSingle())
                .doOnSuccess(res -> logger.info("TRY execute complete"))
                .doOnError(ex -> logger.warn("TRY execute failed", ex))
                .subscribeOn(Schedulers.io())
                .subscribe(Functions.emptyConsumer(), future::completeExceptionally);

        Single<String> result = SingleInterop.fromFuture(future);
        if (timeoutMs > 0) {
            result = result.timeout(timeoutMs, TimeUnit.MILLISECONDS);
        }

        logger.info("Wait for result");
        return result
                .doOnSuccess(res -> logger.info("WAIT complete {}", res))
                .doOnError(ex -> logger.warn("WAIT failed", ex))
                .doOnDispose(exec::dispose)
                .doOnEvent((ign, ex) -> exec.dispose());
    }

    protected abstract Try<Value> execute(CompletableFuture<String> future,
                                          PolyglotContext context,
                                          PolyglotSource source,
                                          String functionName,
                                          Object... functionArgs);

    private Object[] convertArgs(PolyglotContext context, Object... functionArgs) {
        PolyglotInterop interop = context.getInterop();

        return Arrays.stream(functionArgs)
                .map(obj -> convertArg(interop, obj))
                .toArray();
    }

    private Object convertArg(PolyglotInterop interop, Object obj) {
        if (Objects.isNull(obj)) {
            return null;
        } else if (obj instanceof DnpContextJs || obj instanceof MPFContextJs) {
            return obj;
        } else if (obj.getClass().isAnnotationPresent(PolyglotHostObject.class)) {
            return obj;
        } else {
            return interop.toGuestObject(obj);
        }
    }
}
