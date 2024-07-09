package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.polyglot.CancellationToken;
import com.tracelink.dnp.sdk.polyglot.CancellationTokenSource;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import hu.akarnokd.rxjava2.interop.SingleInterop;
import io.reactivex.Single;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.concurrent.CompletionStage;

@JsClass(displayName = "Promise", isGeneric = true)
public abstract class Promise<T> implements PromiseExecutor {

    protected final PolyglotContext context;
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
        String jsStack = Context.getCurrent().eval("js", "new Error().stack").asString();
        CancellationToken token = CancellationTokenSource.getToken();

        CompletionStage<T> completionStage = source.to(SingleInterop.get());
        completionStage.whenComplete((result, ex) -> {
            context.enter();

            // Transfer the previous token to the new thread
            CancellationTokenSource.setToken(token);

            try {
                if (result != null) {
                    resolve(onResolve, result);
                } else {
                    reject(onReject, ex, jsStack);
                }
            } catch (Throwable th) {
                logger.error("Failed to resolve/reject JavaScript Promise", th);
                token.cancel(th);
            } finally {
                CancellationTokenSource.removeToken();
                context.leave();
            }
        });
    }

    public Value toPromise() {
        return context.getBindings().getMember("Promise").newInstance(this);
    }

    abstract Value convertResponseToValue(T resp);

    private void resolve(Value onResolve, T resp) {
        Value data = convertResponseToValue(resp);
        onResolve.executeVoid(data);
    }

    private void reject(Value onReject, Throwable ex, String jsStack) {
        Value data = JavaScriptErrorUtils.javaExceptionToError(context, logger, ex, trimStack(jsStack));
        onReject.executeVoid(data);
    }

    private static String trimStack(String jsStack) {
        // Remove the bogus entries
        // First line is just the word "Error"
        int idx = jsStack.indexOf("\n");
        jsStack = jsStack.substring(idx);

        // If the next entry is "Unnamed:1:1" remove it, otherwise just leave it as-is
        return jsStack.replace("\n    at Unnamed:1:1", "");
    }
}
