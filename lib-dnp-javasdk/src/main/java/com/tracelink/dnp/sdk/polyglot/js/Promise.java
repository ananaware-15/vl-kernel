package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import hu.akarnokd.rxjava2.interop.SingleInterop;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.concurrent.CompletionStage;

public abstract class Promise<T> implements PromiseExecutor {

    private final PolyglotContext context;
    private final ContextLogger logger;
    private final Single<T> source;

    /**
     * Construct Promise.
     *
     * @param context - Polyglot context
     * @param logger  - Logger
     * @param source  - Source single
     */
    public Promise(PolyglotContext context, ContextLogger logger, Single<T> source) {
        this.context = context;
        this.logger = logger;
        this.source = source;
    }

    /**
     * Called by JavaScript when the promise is created.
     *
     * @param onResolve - Callback to resolve the promise
     * @param onReject  - Callback to reject the promise
     */
    @HostAccess.Export
    public void onPromiseCreation(Value onResolve, Value onReject) {
        logger.info("onPromiseCreation ");
        CompletionStage<T> completionStage = source.to(SingleInterop.get());
        completionStage.whenComplete((result, ex) -> {
            logger.info("onPromiseCreation - stage complete {} : {}", result, ex);
            if (result != null) {
                tryResolve(result, onResolve, onReject);
            } else {
                onReject.execute(exToValue(ex));
            }
        });
    }

    public Value toPromise() {
        return context.getBindings().getMember("Promise").newInstance(this);
    }

    abstract Value convertResponseToValue(T resp);

    private void tryResolve(T resp, Value onResolve, Value onReject) {
        logger.info("Promise: tryResolve resp={}", resp);
        try {
            Value data = convertResponseToValue(resp);
            onResolve.execute(data);
        } catch (Exception ex) {
            onReject.execute(exToValue(ex));
        }
    }

    private Value exToValue(Throwable ex) {
        return JavaScriptErrorUtils.javaExceptionToError(context, logger, ex);
    }
}
