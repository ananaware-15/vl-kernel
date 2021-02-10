package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Completable;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class JsCompletable implements JsPromise {

    private final Completable source;
    private final ContextLogger logger;

    public JsCompletable(Completable source, ContextLogger logger) {
        this.source = source;
        this.logger = logger;
    }

    @Override
    @HostAccess.Export
    public void then(Value onResolve, Value onReject) {
        source.toObservable()
                .blockingSubscribe(x -> { /* Required by interface but not used */ },
                        ex -> onReject.execute(exToValue(ex)),
                        () -> tryResolve(onResolve, onReject));
    }

    private void tryResolve(Value onResolve, Value onReject) {
        logger.debug("JsJava: tryResolve");
        try {
            onResolve.execute(Value.asValue(null));
        } catch (Exception ex) {
            onReject.execute(exToValue(ex));
        }
    }

    private Value exToValue(Throwable ex) {
        logger.error("JsJava: Java call failed", ex);
        return JsUtils.wrapObjectForJavaScript(new JsError(ex));
    }
}
